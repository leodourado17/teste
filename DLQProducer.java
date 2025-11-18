
package com.example.kafka.reserve.error;

import com.example.kafka.reserve.model.Reserva;
import com.example.kafka.reserve.model.ReservaError;
import com.example.kafka.reserve.serialization.CustomSerdes;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.Serdes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Produtor para Dead Letter Queue (DLQ).
 * 
 * Esta classe é responsável por enviar registros que falharam no
 * processamento para o tópico DLQ, garantindo que:
 * - Nenhum registro seja perdido
 * - Erros sejam rastreáveis
 * - Reprocessamento manual seja possível
 * 
 * Características:
 * - Envio síncrono com confirmação (para garantir entrega)
 * - Timeout configurável
 * - Logging detalhado
 * - Metadata completa sobre o erro
 * 
 * O DLQ permite:
 * - Análise de erros recorrentes
 * - Reprocessamento de registros corrigidos
 * - Alertas e monitoramento
 * - Auditoria completa de falhas
 */
public class DLQProducer {
    
    private static final Logger logger = LoggerFactory.getLogger(DLQProducer.class);
    private static final int TIMEOUT_SEGUNDOS = 10;
    
    private final KafkaProducer<String, ReservaError> producer;
    private final String dlqTopicName;
    
    /**
     * Construtor do DLQProducer.
     * 
     * @param bootstrapServers Endereço dos servidores Kafka
     * @param dlqTopicName Nome do tópico DLQ
     */
    public DLQProducer(String bootstrapServers, String dlqTopicName) {
        this.dlqTopicName = dlqTopicName;
        this.producer = createProducer(bootstrapServers);
        
        logger.info("DLQProducer inicializado. Tópico DLQ: {}", dlqTopicName);
    }
    
    /**
     * Cria e configura o KafkaProducer.
     */
    private KafkaProducer<String, ReservaError> createProducer(String bootstrapServers) {
        Properties props = new Properties();
        
        // Configurações básicas
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "dlq-producer");
        
        // Serializadores
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, 
                Serdes.String().serializer().getClass().getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                CustomSerdes.reservaErrorSerde().serializer().getClass().getName());
        
        // Configurações de confiabilidade
        // ACKS=all para garantir que o registro foi replicado
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        
        // Aumenta retries para garantir entrega
        props.put(ProducerConfig.RETRIES_CONFIG, 5);
        
        // Habilita idempotência para evitar duplicatas
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        
        // Configurações de performance
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        props.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        
        return new KafkaProducer<>(props);
    }
    
    /**
     * Envia uma reserva com erro para o DLQ.
     * 
     * @param reserva Reserva que falhou no processamento
     * @param exception Exceção que causou a falha
     * @param tentativas Número de tentativas realizadas
     * @param contexto Informações adicionais sobre o contexto do erro
     * @return true se enviado com sucesso, false caso contrário
     */
    public boolean enviarParaDLQ(
            Reserva reserva, 
            Exception exception, 
            int tentativas,
            String contexto) {
        
        try {
            // Cria objeto de erro com todos os detalhes
            ReservaError reservaError = ReservaError.fromException(
                    reserva, exception, tentativas, contexto);
            
            // Usa o ID da operação como chave (garante ordem no DLQ)
            String chave = reserva.getIdOperacao();
            
            // Cria registro Kafka
            ProducerRecord<String, ReservaError> record = 
                    new ProducerRecord<>(dlqTopicName, chave, reservaError);
            
            // Adiciona headers com metadata
            record.headers().add("error.type", 
                    exception.getClass().getName().getBytes());
            record.headers().add("original.topic", "TopicReserve".getBytes());
            record.headers().add("retry.count", 
                    String.valueOf(tentativas).getBytes());
            
            logger.warn("Enviando reserva {} para DLQ após {} tentativas. Erro: {}", 
                    reserva.getIdOperacao(), tentativas, exception.getMessage());
            
            // Envia de forma SÍNCRONA (com timeout) para garantir entrega
            Future<RecordMetadata> future = producer.send(record);
            RecordMetadata metadata = future.get(TIMEOUT_SEGUNDOS, TimeUnit.SECONDS);
            
            logger.info("Reserva {} enviada com sucesso para DLQ. Partition: {}, Offset: {}", 
                    reserva.getIdOperacao(), metadata.partition(), metadata.offset());
            
            return true;
            
        } catch (ExecutionException e) {
            logger.error("Erro ao enviar reserva {} para DLQ: {}", 
                    reserva.getIdOperacao(), e.getCause().getMessage(), e);
            return false;
            
        } catch (TimeoutException e) {
            logger.error("Timeout ao enviar reserva {} para DLQ após {}s", 
                    reserva.getIdOperacao(), TIMEOUT_SEGUNDOS, e);
            return false;
            
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.error("Envio para DLQ interrompido para reserva: {}", 
                    reserva.getIdOperacao(), e);
            return false;
            
        } catch (Exception e) {
            logger.error("Erro inesperado ao enviar reserva {} para DLQ", 
                    reserva.getIdOperacao(), e);
            return false;
        }
    }
    
    /**
     * Fecha o produtor e libera recursos.
     * Deve ser chamado ao encerrar a aplicação.
     */
    public void close() {
        logger.info("Fechando DLQProducer...");
        try {
            producer.flush();  // Garante que todas as mensagens foram enviadas
            producer.close(Duration.ofSeconds(5));
            logger.info("DLQProducer fechado com sucesso");
        } catch (Exception e) {
            logger.error("Erro ao fechar DLQProducer", e);
        }
    }
    
    /**
     * Força o flush de mensagens pendentes.
     */
    public void flush() {
        producer.flush();
    }
    
    /**
     * Obtém o nome do tópico DLQ.
     */
    public String getDlqTopicName() {
        return dlqTopicName;
    }
}
