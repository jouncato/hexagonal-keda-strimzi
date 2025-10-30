// src/infrastructure/adapters/KafkaConsumerAdapter.js
import { Kafka } from 'kafkajs';
import { FlightDataConsumer } from '../../domain/ports/FlightDataConsumer.js';
import { kafkaConfig } from '../config/kafka.js';

/**
 * Adaptador para Kafka Consumer
 * Implementa el puerto FlightDataConsumer
 */
export class KafkaConsumerAdapter extends FlightDataConsumer {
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
      sasl: this.config.sasl
    });
    
    this.consumer = this.kafka.consumer({
      groupId: this.config.groupId,
      sessionTimeout: this.config.sessionTimeout,
      heartbeatInterval: this.config.heartbeatInterval,
      maxBytesPerPartition: this.config.maxBytesPerPartition,
      maxWaitTimeInMs: this.config.maxWaitTimeInMs
    });
  }

  /**
   * Conecta con Kafka y se suscribe al topic
   * @returns {Promise<void>}
   */
  async connect() {
    try {
      await this.consumer.connect();
      this.logger.info(`Conectado a Kafka como consumidor del grupo ${this.config.groupId}`);
      
      await this.consumer.subscribe({
        topic: this.config.topic,
        fromBeginning: false
      });
      
      this.logger.info(`Suscrito al topic ${this.config.topic}`);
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
      await this.consumer.disconnect();
      this.logger.info('Desconectado de Kafka');
    } catch (error) {
      this.logger.error(`Error desconectando de Kafka: ${error.message}`);
      throw error;
    }
  }

  /**
   * Suscribe a la recepción de mensajes
   * @param {Function} messageHandler - Función que procesa los mensajes recibidos
   * @returns {Promise<void>}
   */
  async subscribe(messageHandler) {
    try {
      await this.consumer.run({
        autoCommit: this.config.autoCommit,
        autoCommitInterval: this.config.autoCommitInterval,
        eachMessage: async ({ topic, partition, message }) => {
          try {
            this.logger.debug(`Mensaje recibido de ${topic}[${partition}]`);
            await messageHandler(message);
          } catch (error) {
            this.logger.error(`Error procesando mensaje: ${error.message}`);
          }
        }
      });
      
      this.logger.info('Consumidor de Kafka iniciado');
    } catch (error) {
      this.logger.error(`Error iniciando consumidor de Kafka: ${error.message}`);
      throw error;
    }
  }
}