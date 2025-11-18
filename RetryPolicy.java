
package com.example.kafka.reserve.error;

import lombok.Builder;
import lombok.Data;

import java.time.Duration;

/**
 * Configuração de política de retry.
 * 
 * Define como as tentativas de reprocessamento devem ser realizadas
 * em caso de falha.
 * 
 * Características:
 * - Número máximo de tentativas
 * - Delay inicial entre tentativas
 * - Multiplicador para backoff exponencial
 * - Delay máximo (para evitar esperas muito longas)
 * - Jitter (aleatoriedade para evitar thundering herd)
 */
@Data
@Builder
public class RetryPolicy {
    
    /**
     * Número máximo de tentativas de reprocessamento.
     * Após este número, o registro vai para DLQ.
     */
    @Builder.Default
    private final int maxTentativas = 3;
    
    /**
     * Delay inicial entre tentativas.
     */
    @Builder.Default
    private final Duration delayInicial = Duration.ofMillis(100);
    
    /**
     * Multiplicador para backoff exponencial.
     * A cada tentativa, o delay é multiplicado por este valor.
     * Ex: com multiplicador 2.0, delays serão: 100ms, 200ms, 400ms, 800ms...
     */
    @Builder.Default
    private final double multiplicadorBackoff = 2.0;
    
    /**
     * Delay máximo entre tentativas.
     * Mesmo com backoff exponencial, o delay nunca excederá este valor.
     */
    @Builder.Default
    private final Duration delayMaximo = Duration.ofSeconds(30);
    
    /**
     * Habilita jitter (aleatoriedade) nos delays.
     * Ajuda a evitar o problema de "thundering herd" onde múltiplos
     * processos fazem retry ao mesmo tempo.
     */
    @Builder.Default
    private final boolean habilitarJitter = true;
    
    /**
     * Calcula o delay para uma tentativa específica.
     * 
     * @param numeroTentativa Número da tentativa (começando em 1)
     * @return Duration do delay a ser aplicado
     */
    public Duration calcularDelay(int numeroTentativa) {
        if (numeroTentativa <= 0) {
            return Duration.ZERO;
        }
        
        // Calcula delay com backoff exponencial
        long delayMs = delayInicial.toMillis();
        for (int i = 1; i < numeroTentativa; i++) {
            delayMs = (long) (delayMs * multiplicadorBackoff);
        }
        
        // Aplica limite máximo
        delayMs = Math.min(delayMs, delayMaximo.toMillis());
        
        // Aplica jitter se habilitado (randomiza entre 0% e 100% do delay)
        if (habilitarJitter) {
            delayMs = (long) (delayMs * (0.5 + Math.random() * 0.5));
        }
        
        return Duration.ofMillis(delayMs);
    }
    
    /**
     * Verifica se deve fazer retry com base no número de tentativas.
     * 
     * @param numeroTentativa Número da tentativa atual
     * @return true se deve tentar novamente, false se deve enviar para DLQ
     */
    public boolean deveRetentar(int numeroTentativa) {
        return numeroTentativa < maxTentativas;
    }
    
    /**
     * Cria uma política de retry padrão conservadora.
     */
    public static RetryPolicy padrao() {
        return RetryPolicy.builder().build();
    }
    
    /**
     * Cria uma política de retry agressiva (mais tentativas, delays menores).
     */
    public static RetryPolicy agressiva() {
        return RetryPolicy.builder()
                .maxTentativas(5)
                .delayInicial(Duration.ofMillis(50))
                .multiplicadorBackoff(1.5)
                .delayMaximo(Duration.ofSeconds(10))
                .build();
    }
    
    /**
     * Cria uma política de retry conservadora (menos tentativas, delays maiores).
     */
    public static RetryPolicy conservadora() {
        return RetryPolicy.builder()
                .maxTentativas(2)
                .delayInicial(Duration.ofMillis(500))
                .multiplicadorBackoff(3.0)
                .delayMaximo(Duration.ofMinutes(1))
                .build();
    }
}
