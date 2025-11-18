
package com.example.kafka.reserve.error;

import com.example.kafka.reserve.model.Reserva;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.Callable;

/**
 * Classe central para tratamento de erros e retry.
 * 
 * Esta classe coordena:
 * - Políticas de retry com backoff exponencial
 * - Circuit Breaker para proteção contra falhas em cascata
 * - Logging detalhado de erros
 * - Decisões sobre envio para DLQ
 * 
 * Uso típico:
 * <pre>
 * ErrorHandler handler = new ErrorHandler(RetryPolicy.padrao());
 * ResultadoProcessamento resultado = handler.executarComRetry(
 *     reserva,
 *     () -> processarReserva(reserva)
 * );
 * </pre>
 */
public class ErrorHandler {
    
    private static final Logger logger = LoggerFactory.getLogger(ErrorHandler.class);
    
    private final RetryPolicy retryPolicy;
    private final CircuitBreaker circuitBreaker;
    
    /**
     * Resultado do processamento com retry.
     */
    public static class ResultadoProcessamento<T> {
        private final boolean sucesso;
        private final T resultado;
        private final Exception erro;
        private final int tentativas;
        
        private ResultadoProcessamento(boolean sucesso, T resultado, Exception erro, int tentativas) {
            this.sucesso = sucesso;
            this.resultado = resultado;
            this.erro = erro;
            this.tentativas = tentativas;
        }
        
        public static <T> ResultadoProcessamento<T> sucesso(T resultado, int tentativas) {
            return new ResultadoProcessamento<>(true, resultado, null, tentativas);
        }
        
        public static <T> ResultadoProcessamento<T> falha(Exception erro, int tentativas) {
            return new ResultadoProcessamento<>(false, null, erro, tentativas);
        }
        
        public boolean isSucesso() { return sucesso; }
        public T getResultado() { return resultado; }
        public Exception getErro() { return erro; }
        public int getTentativas() { return tentativas; }
    }
    
    /**
     * Construtor do ErrorHandler.
     * 
     * @param retryPolicy Política de retry a ser usada
     */
    public ErrorHandler(RetryPolicy retryPolicy) {
        this.retryPolicy = retryPolicy;
        this.circuitBreaker = new CircuitBreaker(
                "ReserveProcessor",
                5,  // Abre após 5 falhas consecutivas
                Duration.ofMinutes(1)  // Tenta recuperar após 1 minuto
        );
    }
    
    /**
     * Executa uma operação com retry automático em caso de falha.
     * 
     * @param reserva Reserva sendo processada (para contexto e logging)
     * @param operacao Operação a ser executada
     * @param <T> Tipo do resultado da operação
     * @return ResultadoProcessamento contendo sucesso/falha e detalhes
     */
    public <T> ResultadoProcessamento<T> executarComRetry(
            Reserva reserva, 
            Callable<T> operacao) {
        
        int tentativa = 0;
        Exception ultimoErro = null;
        
        while (tentativa < retryPolicy.getMaxTentativas()) {
            tentativa++;
            
            // Verifica circuit breaker
            if (!circuitBreaker.podeExecutar()) {
                logger.error("Circuit breaker aberto, não executando operação para reserva: {}", 
                        reserva.getIdOperacao());
                return ResultadoProcessamento.falha(
                        new RuntimeException("Circuit breaker aberto"), tentativa);
            }
            
            try {
                logger.debug("Tentativa {}/{} de processar reserva: {}", 
                        tentativa, retryPolicy.getMaxTentativas(), reserva.getIdOperacao());
                
                // Executa a operação
                T resultado = operacao.call();
                
                // Sucesso!
                logger.info("Reserva processada com sucesso na tentativa {}: {}", 
                        tentativa, reserva.getIdOperacao());
                circuitBreaker.registrarSucesso();
                return ResultadoProcessamento.sucesso(resultado, tentativa);
                
            } catch (Exception e) {
                ultimoErro = e;
                circuitBreaker.registrarFalha();
                
                logger.warn("Erro na tentativa {}/{} para reserva {}: {}", 
                        tentativa, retryPolicy.getMaxTentativas(), 
                        reserva.getIdOperacao(), e.getMessage());
                
                // Se ainda pode retentar, aplica delay
                if (retryPolicy.deveRetentar(tentativa)) {
                    Duration delay = retryPolicy.calcularDelay(tentativa);
                    logger.info("Aguardando {}ms antes da próxima tentativa...", 
                            delay.toMillis());
                    
                    try {
                        Thread.sleep(delay.toMillis());
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        logger.error("Retry interrompido para reserva: {}", 
                                reserva.getIdOperacao());
                        return ResultadoProcessamento.falha(ie, tentativa);
                    }
                } else {
                    // Esgotou tentativas
                    logger.error("Esgotadas {} tentativas para reserva {}. " +
                            "Enviando para DLQ.", tentativa, reserva.getIdOperacao());
                    break;
                }
            }
        }
        
        // Se chegou aqui, todas as tentativas falharam
        return ResultadoProcessamento.falha(ultimoErro, tentativa);
    }
    
    /**
     * Determina se um erro é recuperável (deve fazer retry) ou fatal (enviar para DLQ).
     * 
     * @param exception Exceção ocorrida
     * @return true se deve fazer retry, false se deve enviar direto para DLQ
     */
    public boolean isErroRecuperavel(Exception exception) {
        // Erros de validação não são recuperáveis
        if (exception instanceof IllegalArgumentException ||
            exception instanceof NullPointerException) {
            return false;
        }
        
        // Erros de serialização geralmente não são recuperáveis
        if (exception.getClass().getName().contains("SerializationException")) {
            return false;
        }
        
        // Timeouts e erros de rede são recuperáveis
        if (exception.getClass().getName().contains("TimeoutException") ||
            exception.getClass().getName().contains("IOException")) {
            return true;
        }
        
        // Por padrão, considera recuperável
        return true;
    }
    
    /**
     * Obtém a política de retry configurada.
     */
    public RetryPolicy getRetryPolicy() {
        return retryPolicy;
    }
    
    /**
     * Obtém o circuit breaker.
     */
    public CircuitBreaker getCircuitBreaker() {
        return circuitBreaker;
    }
    
    /**
     * Registra métricas e estatísticas de erro.
     */
    public void logEstatisticas() {
        logger.info("=== Estatísticas do ErrorHandler ===");
        logger.info(circuitBreaker.getEstatisticas());
        logger.info("Política de Retry: maxTentativas={}, delayInicial={}ms", 
                retryPolicy.getMaxTentativas(), 
                retryPolicy.getDelayInicial().toMillis());
    }
}
