package com.example.kafka.reserve.config;

import com.example.kafka.reserve.serialization.CustomSerdes;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * Classe de configuração para Kafka Streams.
 * 
 * Esta classe centraliza todas as configurações necessárias para:
 * - Kafka Streams application
 * - Exactly-once semantics
 * - Configurações transacionais
 * - Serdes padrão
 * - Configurações de performance e confiabilidade
 * 
 * Configurações críticas para exactly-once:
 * - processing.guarantee=exactly_once_v2
 * - enable.idempotence=true
 * - acks=all
 * - max.in.flight.requests.per.connection=5
 * 
 * A configuração usa um arquivo application.properties externo,
 * mas fornece valores padrão sensatos.
 */
public class KafkaConfig {
    
    private static final Logger logger = LoggerFactory.getLogger(KafkaConfig.class);
    
    // Nomes dos tópicos
    public static final String TOPIC_RESERVE = "TopicReserve";
    public static final String TOPIC_RESERVE_DLQ = "TopicReserveDLQ";
    public static final String TOPIC_RESERVE_REGISTRO = "TopicReserveRegistroDeOperacoes";
    public static final String TOPIC_RESERVE_GLOBAL_KTABLE = "TopicReserveGlobalKtable";
    
    // Configurações padrão
    private static final String DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String DEFAULT_APPLICATION_ID = "kafka-reserve-flow-application";
    private static final String DEFAULT_STATE_DIR = "/tmp/kafka-streams";
    
    /**
     * Cria as propriedades de configuração do Kafka Streams.
     * 
     * @param propertiesFilePath Caminho para arquivo de properties (pode ser null)
     * @return Properties configurado para Kafka Streams
     */
    public static Properties createStreamProperties(String propertiesFilePath) {
        Properties props = new Properties();
        
        // Carrega propriedades do arquivo se fornecido
        if (propertiesFilePath != null) {
            loadPropertiesFromFile(props, propertiesFilePath);
        }
        
        // Aplica configurações obrigatórias (sobrescreve se necessário)
        applyMandatoryConfigs(props);
        
        // Aplica configurações de exactly-once
        applyExactlyOnceConfigs(props);
        
        // Aplica configurações de performance
        applyPerformanceConfigs(props);
        
        // Aplica configurações de serdes padrão
        applyDefaultSerdes(props);
        
        // Log das configurações aplicadas
        logConfigurations(props);
        
        return props;
    }
    
    /**
     * Carrega propriedades de um arquivo.
     */
    private static void loadPropertiesFromFile(Properties props, String filePath) {
        try (InputStream input = new FileInputStream(filePath)) {
            props.load(input);
            logger.info("Propriedades carregadas do arquivo: {}", filePath);
        } catch (IOException e) {
            logger.warn("Não foi possível carregar arquivo de propriedades: {}. " +
                    "Usando configurações padrão.", filePath);
        }
    }
    
    /**
     * Aplica configurações obrigatórias.
     */
    private static void applyMandatoryConfigs(Properties props) {
        // Application ID - identifica uniquely esta aplicação
        props.putIfAbsent(StreamsConfig.APPLICATION_ID_CONFIG, DEFAULT_APPLICATION_ID);
        
        // Bootstrap servers - endereço dos brokers Kafka
        props.putIfAbsent(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, DEFAULT_BOOTSTRAP_SERVERS);
        
        // Diretório de estado para stores locais
        props.putIfAbsent(StreamsConfig.STATE_DIR_CONFIG, DEFAULT_STATE_DIR);
        
        // Client ID para identificação
        props.putIfAbsent(StreamsConfig.CLIENT_ID_CONFIG, 
                DEFAULT_APPLICATION_ID + "-client");
    }
    
    /**
     * Aplica configurações para exactly-once semantics.
     * 
     * CRÍTICO: Estas configurações garantem que cada registro seja
     * processado exatamente uma vez, mesmo em caso de falhas.
     */
    private static void applyExactlyOnceConfigs(Properties props) {
        // Habilita exactly-once semantics (versão 2, mais performática)
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, 
                StreamsConfig.EXACTLY_ONCE_V2);
        
        // Configurações para producer embutido
        // ACKS=all garante que o registro foi replicado
        props.put(StreamsConfig.producerPrefix(org.apache.kafka.clients.producer.ProducerConfig.ACKS_CONFIG), 
                "all");
        
        // Habilita idempotência (previne duplicatas)
        props.put(StreamsConfig.producerPrefix(org.apache.kafka.clients.producer.ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG), 
                "true");
        
        // Permite múltiplas requisições em flight com idempotência
        props.put(StreamsConfig.producerPrefix(org.apache.kafka.clients.producer.ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION), 
                "5");
        
        // Configurações de commit
        // Intervalo de commit menor para reduzir janela de reprocessamento
        props.putIfAbsent(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, "1000");
        
        // Isolation level para transações
        props.put(StreamsConfig.consumerPrefix(ConsumerConfig.ISOLATION_LEVEL_CONFIG), 
                "read_committed");
        
        logger.info("Exactly-once semantics habilitado (EXACTLY_ONCE_V2)");
    }
    
    /**
     * Aplica configurações de performance e confiabilidade.
     */
    private static void applyPerformanceConfigs(Properties props) {
        // Cache size para state stores (10MB por padrão)
        props.putIfAbsent(StreamsConfig.CACHE_MAX_BYTES_BUFFERING_CONFIG, 10 * 1024 * 1024);
        
        // Número de threads para processamento paralelo
        props.putIfAbsent(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 2);
        
        // Configurações de rebalanceamento
        // Timeout de sessão - tempo para considerar um consumidor morto
        props.putIfAbsent(StreamsConfig.consumerPrefix(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG), 
                "30000");
        
        // Intervalo de heartbeat
        props.putIfAbsent(StreamsConfig.consumerPrefix(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG), 
                "3000");
        
        // Max poll interval - tempo máximo entre polls
        props.putIfAbsent(StreamsConfig.consumerPrefix(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG), 
                "300000");
        
        // Configurações de retry do producer
        props.put(StreamsConfig.producerPrefix(org.apache.kafka.clients.producer.ProducerConfig.RETRIES_CONFIG), 
                Integer.MAX_VALUE);
        
        // Timeout de requisições
        props.put(StreamsConfig.producerPrefix(org.apache.kafka.clients.producer.ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG), 
                "30000");
        
        // Compressão para economizar banda
        props.putIfAbsent(StreamsConfig.producerPrefix(org.apache.kafka.clients.producer.ProducerConfig.COMPRESSION_TYPE_CONFIG), 
                "snappy");
        
        // Handler para erros de deserialização
        // LogAndContinue: registra o erro e continua processamento (recomendado para produção)
        props.putIfAbsent(StreamsConfig.DEFAULT_DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG,
                "org.apache.kafka.streams.errors.LogAndContinueExceptionHandler");
        
        logger.info("Configurações de performance aplicadas");
    }
    
    /**
     * Aplica configurações de serdes padrão.
     */
    private static void applyDefaultSerdes(Properties props) {
        // Serde padrão para chaves (String)
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, 
                Serdes.String().getClass().getName());
        
        // Serde padrão para valores (String como fallback)
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, 
                Serdes.String().getClass().getName());
        
        logger.info("Serdes padrão configurados");
    }
    
    /**
     * Loga as configurações aplicadas (sem dados sensíveis).
     */
    private static void logConfigurations(Properties props) {
        logger.info("=== Configurações Kafka Streams ===");
        logger.info("Application ID: {}", props.getProperty(StreamsConfig.APPLICATION_ID_CONFIG));
        logger.info("Bootstrap Servers: {}", props.getProperty(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG));
        logger.info("Processing Guarantee: {}", props.getProperty(StreamsConfig.PROCESSING_GUARANTEE_CONFIG));
        logger.info("Num Stream Threads: {}", props.getProperty(StreamsConfig.NUM_STREAM_THREADS_CONFIG));
        logger.info("State Dir: {}", props.getProperty(StreamsConfig.STATE_DIR_CONFIG));
        logger.info("===================================");
    }
    
    /**
     * Valida as configurações.
     * 
     * @param props Properties a serem validadas
     * @throws IllegalArgumentException se configuração inválida
     */
    public static void validateConfig(Properties props) {
        // Valida bootstrap servers
        String bootstrapServers = props.getProperty(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG);
        if (bootstrapServers == null || bootstrapServers.trim().isEmpty()) {
            throw new IllegalArgumentException("Bootstrap servers não configurado");
        }
        
        // Valida application ID
        String applicationId = props.getProperty(StreamsConfig.APPLICATION_ID_CONFIG);
        if (applicationId == null || applicationId.trim().isEmpty()) {
            throw new IllegalArgumentException("Application ID não configurado");
        }
        
        logger.info("Configurações validadas com sucesso");
    }
    
    /**
     * Obtém configuração customizada para desenvolvimento local.
     */
    public static Properties createDevProperties() {
        Properties props = createStreamProperties(null);
        
        // Sobrescreve com configurações de dev
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.STATE_DIR_CONFIG, "/tmp/kafka-streams-dev");
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);
        
        logger.info("Configurações de desenvolvimento criadas");
        return props;
    }
    
    /**
     * Obtém configuração customizada para produção.
     */
    public static Properties createProdProperties(String bootstrapServers) {
        Properties props = createStreamProperties(null);
        
        // Sobrescreve com configurações de produção
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 4);
        props.put(StreamsConfig.CACHE_MAX_BYTES_BUFFERING_CONFIG, 50 * 1024 * 1024);
        
        // Configurações mais agressivas de retry e timeout
        props.put(StreamsConfig.producerPrefix(org.apache.kafka.clients.producer.ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG), 
                "60000");
        props.put(StreamsConfig.consumerPrefix(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG), 
                "600000");
        
        logger.info("Configurações de produção criadas");
        return props;
    }
}
