
package com.example.kafka.reserve.error;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Implementação do padrão Circuit Breaker.
 * 
 * O Circuit Breaker protege o sistema contra falhas em cascata,
 * interrompendo temporariamente o processamento quando muitos erros
 * ocorrem em sequência.
 * 
 * Estados:
 * - CLOSED: Estado normal, processamento acontece normalmente
 * - OPEN: Circuito aberto, rejeita requisições imediatamente
 * - HALF_OPEN: Estado de teste, permite algumas requisições para verificar recuperação
 * 
 * Características:
 * - Threshold de falhas para abrir o circuito
 * - Timeout para tentar recuperação
 * - Contadores de sucesso/falha
 * - Thread-safe usando AtomicReference
 */
public class CircuitBreaker {
    
    private static final Logger logger = LoggerFactory.getLogger(CircuitBreaker.class);
    
    /**
     * Estados possíveis do Circuit Breaker.
     */
    public enum Estado {
        CLOSED,    // Circuito fechado, operação normal
        OPEN,      // Circuito aberto, rejeita requisições
        HALF_OPEN  // Meio aberto, testando recuperação
    }
    
    private final String nome;
    private final int thresholdFalhas;
    private final Duration timeoutRecuperacao;
    private final AtomicInteger contadorFalhas;
    private final AtomicInteger contadorSucessos;
    private final AtomicReference<Estado> estadoAtual;
    private final AtomicReference<Instant> ultimaFalha;
    
    /**
     * Construtor do Circuit Breaker.
     * 
     * @param nome Nome do circuit breaker (para logging)
     * @param thresholdFalhas Número de falhas consecutivas para abrir o circuito
     * @param timeoutRecuperacao Tempo de espera antes de tentar recuperação
     */
    public CircuitBreaker(String nome, int thresholdFalhas, Duration timeoutRecuperacao) {
        this.nome = nome;
        this.thresholdFalhas = thresholdFalhas;
        this.timeoutRecuperacao = timeoutRecuperacao;
        this.contadorFalhas = new AtomicInteger(0);
        this.contadorSucessos = new AtomicInteger(0);
        this.estadoAtual = new AtomicReference<>(Estado.CLOSED);
        this.ultimaFalha = new AtomicReference<>(null);
    }
    
    /**
     * Verifica se o circuito permite a operação.
     * 
     * @return true se pode executar, false se deve rejeitar
     */
    public boolean podeExecutar() {
        Estado estado = estadoAtual.get();
        
        if (estado == Estado.CLOSED) {
            return true;
        }
        
        if (estado == Estado.OPEN) {
            // Verifica se já passou o tempo de recuperação
            Instant ultimaFalhaInstant = ultimaFalha.get();
            if (ultimaFalhaInstant != null && 
                Duration.between(ultimaFalhaInstant, Instant.now()).compareTo(timeoutRecuperacao) > 0) {
                logger.info("Circuit Breaker [{}]: Tentando recuperação (HALF_OPEN)", nome);
                estadoAtual.set(Estado.HALF_OPEN);
                return true;
            }
            logger.warn("Circuit Breaker [{}]: Circuito ABERTO, rejeitando operação", nome);
            return false;
        }
        
        // Estado HALF_OPEN: permite execução para testar
        return true;
    }
    
    /**
     * Registra uma execução bem-sucedida.
     */
    public void registrarSucesso() {
        Estado estado = estadoAtual.get();
        contadorSucessos.incrementAndGet();
        
        if (estado == Estado.HALF_OPEN) {
            logger.info("Circuit Breaker [{}]: Recuperação bem-sucedida, fechando circuito", nome);
            fecharCircuito();
        }
    }
    
    /**
     * Registra uma falha na execução.
     */
    public void registrarFalha() {
        ultimaFalha.set(Instant.now());
        int falhas = contadorFalhas.incrementAndGet();
        
        logger.warn("Circuit Breaker [{}]: Falha registrada ({}/{})", 
                nome, falhas, thresholdFalhas);
        
        if (falhas >= thresholdFalhas && estadoAtual.get() != Estado.OPEN) {
            abrirCircuito();
        }
    }
    
    /**
     * Abre o circuito (estado OPEN).
     */
    private void abrirCircuito() {
        estadoAtual.set(Estado.OPEN);
        logger.error("Circuit Breaker [{}]: Circuito ABERTO após {} falhas. " +
                "Recuperação em {} segundos", 
                nome, contadorFalhas.get(), timeoutRecuperacao.getSeconds());
    }
    
    /**
     * Fecha o circuito (estado CLOSED).
     */
    private void fecharCircuito() {
        estadoAtual.set(Estado.CLOSED);
        contadorFalhas.set(0);
        contadorSucessos.set(0);
        logger.info("Circuit Breaker [{}]: Circuito FECHADO, operação normal restaurada", nome);
    }
    
    /**
     * Reseta o circuit breaker para o estado inicial.
     */
    public void reset() {
        fecharCircuito();
        ultimaFalha.set(null);
        logger.info("Circuit Breaker [{}]: Reset manual executado", nome);
    }
    
    /**
     * Obtém o estado atual do circuito.
     */
    public Estado getEstado() {
        return estadoAtual.get();
    }
    
    /**
     * Obtém estatísticas do circuit breaker.
     */
    public String getEstatisticas() {
        return String.format("CircuitBreaker[%s] - Estado: %s, Falhas: %d, Sucessos: %d",
                nome, estadoAtual.get(), contadorFalhas.get(), contadorSucessos.get());
    }
}
