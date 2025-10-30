// src/application/services/FlightDataProcessingService.js
import { FlightState } from '../../domain/entities/FlightState.js';

/**
 * Servicio que procesa los datos de vuelos recibidos
 */
export class FlightDataProcessingService {
  /**
   * @param {import('../../domain/ports/FlightDataConsumer.js').FlightDataConsumer} flightDataConsumer
   * @param {import('../../domain/ports/FlightDataRepository.js').FlightDataRepository} flightDataRepository
   * @param {Object} logger - Logger para registrar eventos
   */
  constructor(flightDataConsumer, flightDataRepository, logger) {
    this.flightDataConsumer = flightDataConsumer;
    this.flightDataRepository = flightDataRepository;
    this.logger = logger;
    this.batchSize = parseInt(process.env.BATCH_SIZE || '100', 10);
    this.messageCount = 0;
    this.batchBuffer = [];
    this.lastFlush = Date.now();
    this.flushIntervalMs = parseInt(process.env.FLUSH_INTERVAL_MS || '5000', 10);
  }

  /**
   * Inicia el consumo de datos
   * @returns {Promise<void>}
   */
  async start() {
    this.logger.info('Iniciando consumo de datos de vuelo');
    
    try {
      await this.flightDataConsumer.connect();
      
      // Configurar el manejo periódico del buffer
      this.flushInterval = setInterval(() => {
        this.flushBufferIfNeeded(true);
      }, this.flushIntervalMs);
      
      // Suscribirse a los mensajes
      await this.flightDataConsumer.subscribe(async (message) => {
        await this.processMessage(message);
      });
      
      this.logger.info('Consumidor iniciado correctamente');
    } catch (error) {
      this.logger.error(`Error al iniciar el consumo: ${error.message}`);
      throw error;
    }
  }

  /**
   * Detiene el consumo de datos
   * @returns {Promise<void>}
   */
  async stop() {
    this.logger.info('Deteniendo consumo de datos de vuelo');
    
    if (this.flushInterval) {
      clearInterval(this.flushInterval);
      this.flushInterval = null;
    }
    
    // Procesar mensajes pendientes en el buffer
    await this.flushBuffer();
    
    try {
      await this.flightDataConsumer.disconnect();
      this.logger.info('Consumidor detenido correctamente');
    } catch (error) {
      this.logger.error(`Error al detener el consumo: ${error.message}`);
      throw error;
    }
  }

  /**
   * Procesa un mensaje recibido
   * @param {Object} message - Mensaje recibido
   * @returns {Promise<void>}
   */
  async processMessage(message) {
    try {
      // Extraer datos del mensaje
      const { value, timestamp, headers } = message;
      
      if (!value) {
        this.logger.warn('Mensaje recibido sin valor');
        return;
      }
      
      // Parsear el mensaje a entidad de dominio
      const flightState = FlightState.fromJSON(value.toString());
      
      // Añadir al buffer para procesamiento por lotes
      this.batchBuffer.push(flightState);
      this.messageCount++;
      
      // Si alcanzamos el tamaño del lote, procesar
      await this.flushBufferIfNeeded();
      
    } catch (error) {
      this.logger.error(`Error al procesar mensaje: ${error.message}`);
    }
  }

  /**
   * Envía los datos del buffer al repositorio si se cumple la condición
   * @param {boolean} force - Forzar envío aunque no se alcance el tamaño del lote
   * @returns {Promise<void>}
   */
  async flushBufferIfNeeded(force = false) {
    const currentTime = Date.now();
    const timeThresholdExceeded = (currentTime - this.lastFlush) > this.flushIntervalMs;
    
    if (this.batchBuffer.length > 0 && (this.batchBuffer.length >= this.batchSize || force || timeThresholdExceeded)) {
      await this.flushBuffer();
    }
  }

  /**
   * Envía los datos del buffer al repositorio
   * @returns {Promise<void>}
   */
  async flushBuffer() {
    if (this.batchBuffer.length === 0) {
      return;
    }
    
    const batchToProcess = [...this.batchBuffer];
    this.batchBuffer = [];
    this.lastFlush = Date.now();
    
    try {
      await this.flightDataRepository.saveMany(batchToProcess);
      this.logger.info(`Procesado lote de ${batchToProcess.length} estados de vuelo`);
    } catch (error) {
      this.logger.error(`Error al guardar lote: ${error.message}`);
      // Reintentar individualmente
      for (const flightState of batchToProcess) {
        try {
          await this.flightDataRepository.save(flightState);
        } catch (innerError) {
          this.logger.error(`Error al guardar estado de vuelo ${flightState.icao24}: ${innerError.message}`);
        }
      }
    }
  }

  /**
   * Obtiene las estadísticas de procesamiento
   * @returns {Object}
   */
  getStats() {
    return {
      messagesProcessed: this.messageCount,
      currentBatchSize: this.batchBuffer.length,
      lastFlushTime: new Date(this.lastFlush).toISOString()
    };
  }
}