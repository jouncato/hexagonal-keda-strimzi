// src/infrastructure/adapters/KafkaProducerAdapter.js
import { Kafka, CompressionTypes, Partitioners } from 'kafkajs';
import { FlightDataPublisher } from '../../domain/ports/FlightDataPublisher.js';
import { kafkaConfig } from '../config/kafka.js';

/**
 * Adaptador para Kafka Producer
 * Implementa el puerto FlightDataPublisher
 */
export class KafkaProducerAdapter extends FlightDataPublisher {
  /**
   * @param {Object} config - Configuración para Kafka
   * @param {Object} logger - Logger para registrar eventos
   */
  constructor(config = kafkaConfig, logger) {
    super();
    this.config = config;
    this.logger = logger;
    
    this.kafka = new Kafka({
      clientId: this.config.clientId,
      brokers: this.config.brokers,
      ssl: this.config.ssl,
      sasl: this.config.sasl,
      connectionTimeout: 10000, // 10 segundos para timeout de conexión
      requestTimeout: 30000,    // 30 segundos para timeout de solicitudes
      retry: {
        initialRetryTime: 100,
        retries: 8
      }
    });
    
    this.producer = this.kafka.producer({
      allowAutoTopicCreation: true,
      idempotent: true,
      createPartitioner: Partitioners.DefaultPartitioner, // Usar el particionador por defecto explícitamente
      maxInFlightRequests: 5,
    });
  }

  /**
   * Conecta con Kafka
   * @returns {Promise<void>}
   */
  async connect() {
    try {
      await this.producer.connect();
      this.logger.info('Conectado a Kafka');
    } catch (error) {
      this.logger.error(`Error conectando a Kafka: ${error.message}`);
      throw error;
    }
  }

  /**
   * Desconecta de Kafka
   * @returns {Promise<void>}
   */
  async disconnect() {
    try {
      await this.producer.disconnect();
      this.logger.info('Desconectado de Kafka');
    } catch (error) {
      this.logger.error(`Error desconectando de Kafka: ${error.message}`);
      throw error;
    }
  }

  /**
   * Publica un mensaje en un topic
   * @param {string} topic - Topic de Kafka
   * @param {Object} message - Mensaje a publicar
   * @returns {Promise<void>}
   */
  async publish(topic, message) {
    try {
      await this.producer.send({
        topic,
        compression: CompressionTypes.GZIP,
        messages: [message]
      });
    } catch (error) {
      this.logger.error(`Error publicando en Kafka: ${error.message}`);
      // Intentar reconectar si hay un error de conexión
      if (error.message.includes('Connection') || error.message.includes('Not connected')) {
        this.logger.info('Intentando reconectar al productor de Kafka');
        try {
          await this.producer.connect();
          this.logger.info('Reconexión exitosa');
        } catch (reconnectError) {
          this.logger.error(`Error al reconectar: ${reconnectError.message}`);
        }
      }
      throw error;
    }
  }
}