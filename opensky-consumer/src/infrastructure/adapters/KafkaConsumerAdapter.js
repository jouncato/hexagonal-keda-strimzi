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
            this.logger.debug(`Mensaje recibido de ${topic}[${partition}] @ offset ${message.offset}`);
            await messageHandler(message, { topic, partition });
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

  /**
   * Realiza commit manual de offsets
   * @param {Object} options - Opciones para el commit
   * @param {string} options.topic - Topic del mensaje
   * @param {number} options.partition - Partición del mensaje
   * @param {string} options.offset - Offset del mensaje a commitear
   * @returns {Promise<void>}
   */
  async commitOffsets({ topic, partition, offset }) {
    try {
      await this.consumer.commitOffsets([
        {
          topic,
          partition,
          offset: String(BigInt(offset) + BigInt(1)) // Kafka espera el próximo offset a leer
        }
      ]);
      this.logger.debug(`Offset commiteado: ${topic}[${partition}] @ ${offset}`);
    } catch (error) {
      this.logger.error(`Error commiteando offset: ${error.message}`);
      throw error;
    }
  }

  /**
   * Pausa el consumo de un topic específico
   * @returns {Promise<void>}
   */
  async pause() {
    try {
      this.consumer.pause([{ topic: this.config.topic }]);
      this.logger.info(`Consumo pausado para topic ${this.config.topic}`);
    } catch (error) {
      this.logger.error(`Error pausando consumo: ${error.message}`);
      throw error;
    }
  }

  /**
   * Resume el consumo de un topic específico
   * @returns {Promise<void>}
   */
  async resume() {
    try {
      this.consumer.resume([{ topic: this.config.topic }]);
      this.logger.info(`Consumo resumido para topic ${this.config.topic}`);
    } catch (error) {
      this.logger.error(`Error resumiendo consumo: ${error.message}`);
      throw error;
    }
  }
}