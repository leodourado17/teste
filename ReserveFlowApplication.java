package com.example.kafka.reserve;

import com.example.kafka.reserve.config.KafkaConfig;
import com.example.kafka.reserve.processor.ReserveStreamProcessor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.CountDownLatch;

/**
 * Aplicação principal para processamento de fluxo de reservas.
 * 
 * Esta é a classe main que:
 * 1. Carrega configurações
 * 2. Inicializa o processador Kafka Streams
 * 3. Inicia o processamento
 * 4. Gerencia o ciclo de vida da aplicação
 * 5. Trata sinais de shutdown gracioso
 * 
 * COMO EXECUTAR:
 * 
 * Com arquivo de propriedades:
 *   java -jar kafka-reserve-flow-example.jar /path/to/application.properties
 * 
 * Sem arquivo de propriedades (usa configurações padrão):
 *   java -jar kafka-reserve-flow-example.jar
 * 
 * Modo desenvolvimento:
 *   java -Dmode=dev -jar kafka-reserve-flow-example.jar
 * 
 * Modo produção:
 *   java -Dmode=prod -Dbootstrap.servers=kafka1:9092,kafka2:9092 \
 *        -jar kafka-reserve-flow-example.jar
 * 
 * VARIÁVEIS DE AMBIENTE:
 * - KAFKA_BOOTSTRAP_SERVERS: endereço dos brokers Kafka
 * - KAFKA_APPLICATION_ID: ID único da aplicação
 * - MODE: dev ou prod
 * 
 * REQUISITOS:
 * - Kafka 2.8+ rodando
 * - Tópicos criados (ou auto-create habilitado)
 * - Java 11+
 * 
 * TÓPICOS NECESSÁRIOS:
 * - TopicReserve (entrada)
 * - TopicReserveDLQ (erros)
 * - TopicReserveRegistroDeOperacoes (auditoria)
 * - TopicReserveGlobalKtable (estado)
 */
public class ReserveFlowApplication {
    
    private static final Logger logger = LoggerFactory.getLogger(ReserveFlowApplication.class);
    
    /**
     * Método principal da aplicação.
     * 
     * @param args Argumentos de linha de comando (opcional: caminho para properties)
     */
    public static void main(String[] args) {
        logger.info("╔═══════════════════════════════════════════════════════════╗");
        logger.info("║   Kafka Reserve Flow Application                         ║");
        logger.info("║   Processamento de Reservas com Exactly-Once Semantics   ║");
        logger.info("╚═══════════════════════════════════════════════════════════╝");
        
        try {
            // 1. Carrega configurações
            Properties streamProperties = carregarConfiguracoes(args);
            
            // 2. Valida configurações
            logger.info("Validando configurações...");
            KafkaConfig.validateConfig(streamProperties);
            
            // 3. Cria processador
            logger.info("Criando processador de streams...");
            ReserveStreamProcessor processor = new ReserveStreamProcessor(streamProperties);
            
            // 4. Constrói topologia
            logger.info("Construindo topologia Kafka Streams...");
            processor.buildTopology();
            
            // 5. Configura latch para aguardar sinal de shutdown
            final CountDownLatch latch = new CountDownLatch(1);
            
            // 6. Adiciona shutdown hook
            Runtime.getRuntime().addShutdownHook(new Thread("shutdown-hook") {
                @Override
                public void run() {
                    logger.info("\n╔════════════════════════════════════════════╗");
                    logger.info("║   Recebido sinal de shutdown...            ║");
                    logger.info("╚════════════════════════════════════════════╝");
                    
                    processor.stop();
                    latch.countDown();
                    
                    logger.info("╔════════════════════════════════════════════╗");
                    logger.info("║   Aplicação encerrada com sucesso          ║");
                    logger.info("╚════════════════════════════════════════════╝");
                }
            });
            
            // 7. Inicia processamento
            logger.info("\n╔════════════════════════════════════════════╗");
            logger.info("║   Iniciando processamento...               ║");
            logger.info("╚════════════════════════════════════════════╝\n");
            
            processor.start();
            
            // 8. Imprime informações de status
            imprimirInformacoesStatus(streamProperties);
            
            // 9. Agenda task de métricas periódicas
            agendarLogMetricas(processor);
            
            // 10. Aguarda até receber sinal de shutdown
            logger.info("Aplicação rodando. Pressione Ctrl+C para encerrar.");
            latch.await();
            
        } catch (Exception e) {
            logger.error("Erro fatal na aplicação", e);
            System.exit(1);
        }
    }
    
    /**
     * Carrega configurações da aplicação.
     * 
     * Prioridade:
     * 1. System properties (-D)
     * 2. Variáveis de ambiente
     * 3. Arquivo de properties (se fornecido)
     * 4. Configurações padrão
     */
    private static Properties carregarConfiguracoes(String[] args) {
        String mode = System.getProperty("mode", 
                System.getenv().getOrDefault("MODE", "dev"));
        
        logger.info("Modo de execução: {}", mode.toUpperCase());
        
        Properties props;
        
        if ("prod".equalsIgnoreCase(mode)) {
            // Modo produção
            String bootstrapServers = System.getProperty("bootstrap.servers",
                    System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
            
            logger.info("Carregando configurações de PRODUÇÃO...");
            props = KafkaConfig.createProdProperties(bootstrapServers);
            
        } else if ("dev".equalsIgnoreCase(mode)) {
            // Modo desenvolvimento
            logger.info("Carregando configurações de DESENVOLVIMENTO...");
            props = KafkaConfig.createDevProperties();
            
        } else {
            // Modo padrão com arquivo de properties
            String propertiesFile = args.length > 0 ? args[0] : null;
            
            if (propertiesFile != null) {
                logger.info("Carregando configurações do arquivo: {}", propertiesFile);
            } else {
                logger.info("Carregando configurações PADRÃO (nenhum arquivo fornecido)");
            }
            
            props = KafkaConfig.createStreamProperties(propertiesFile);
        }
        
        // Sobrescreve com system properties se fornecidos
        sobrescreverComSystemProperties(props);
        
        // Sobrescreve com variáveis de ambiente se fornecidas
        sobrescreverComEnvironmentVariables(props);
        
        return props;
    }
    
    /**
     * Sobrescreve propriedades com system properties.
     */
    private static void sobrescreverComSystemProperties(Properties props) {
        if (System.getProperty("bootstrap.servers") != null) {
            props.setProperty("bootstrap.servers", System.getProperty("bootstrap.servers"));
            logger.info("Bootstrap servers sobrescrito via system property");
        }
        
        if (System.getProperty("application.id") != null) {
            props.setProperty("application.id", System.getProperty("application.id"));
            logger.info("Application ID sobrescrito via system property");
        }
    }
    
    /**
     * Sobrescreve propriedades com variáveis de ambiente.
     */
    private static void sobrescreverComEnvironmentVariables(Properties props) {
        String bootstrapServers = System.getenv("KAFKA_BOOTSTRAP_SERVERS");
        if (bootstrapServers != null && !bootstrapServers.isEmpty()) {
            props.setProperty("bootstrap.servers", bootstrapServers);
            logger.info("Bootstrap servers sobrescrito via env var");
        }
        
        String applicationId = System.getenv("KAFKA_APPLICATION_ID");
        if (applicationId != null && !applicationId.isEmpty()) {
            props.setProperty("application.id", applicationId);
            logger.info("Application ID sobrescrito via env var");
        }
    }
    
    /**
     * Imprime informações de status da aplicação.
     */
    private static void imprimirInformacoesStatus(Properties props) {
        logger.info("\n╔════════════════════════════════════════════════════════════╗");
        logger.info("║                    STATUS DA APLICAÇÃO                     ║");
        logger.info("╠════════════════════════════════════════════════════════════╣");
        logger.info("║ Application ID: {}", 
                formatarParaLog(props.getProperty("application.id")));
        logger.info("║ Bootstrap Servers: {}", 
                formatarParaLog(props.getProperty("bootstrap.servers")));
        logger.info("║ Processing Guarantee: {}", 
                formatarParaLog(props.getProperty("processing.guarantee")));
        logger.info("║ State Dir: {}", 
                formatarParaLog(props.getProperty("state.dir")));
        logger.info("╠════════════════════════════════════════════════════════════╣");
        logger.info("║                         TÓPICOS                            ║");
        logger.info("╠════════════════════════════════════════════════════════════╣");
        logger.info("║ Entrada: {}", formatarParaLog(KafkaConfig.TOPIC_RESERVE));
        logger.info("║ DLQ: {}", formatarParaLog(KafkaConfig.TOPIC_RESERVE_DLQ));
        logger.info("║ Registro: {}", formatarParaLog(KafkaConfig.TOPIC_RESERVE_REGISTRO));
        logger.info("║ GlobalKTable: {}", formatarParaLog(KafkaConfig.TOPIC_RESERVE_GLOBAL_KTABLE));
        logger.info("╚════════════════════════════════════════════════════════════╝\n");
    }
    
    /**
     * Formata string para logging alinhado.
     */
    private static String formatarParaLog(String value) {
        if (value == null) {
            return "N/A";
        }
        // Limita tamanho para caber no box
        if (value.length() > 40) {
            return value.substring(0, 37) + "...";
        }
        return value;
    }
    
    /**
     * Agenda logging periódico de métricas.
     */
    private static void agendarLogMetricas(ReserveStreamProcessor processor) {
        Thread metricsThread = new Thread(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    // Aguarda 60 segundos
                    Thread.sleep(60_000);
                    
                    // Loga métricas
                    logger.info("\n=== MÉTRICAS PERIÓDICAS (1 minuto) ===");
                    processor.logMetrics();
                    logger.info("Estado atual: {}", processor.getState());
                    logger.info("======================================\n");
                    
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }, "metrics-logger");
        
        metricsThread.setDaemon(true);
        metricsThread.start();
        
        logger.info("Thread de métricas periódicas iniciada");
    }
}
