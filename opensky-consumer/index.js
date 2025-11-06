// index.js
import 'dotenv/config';
import winston from 'winston';
import http from 'http';
import fs from 'fs';
import path from 'path';
import { KafkaConsumerAdapter } from './src/infrastructure/adapters/KafkaConsumerAdapter.js';
import { ConsoleRepositoryAdapter } from './src/infrastructure/adapters/ConsoleRepositoryAdapter.js';
import { FlightDataProcessingService } from './src/application/services/FlightDataProcessingService.js';
import { ConsoleInterface } from './src/interfaces/cli/ConsoleInterface.js';

// Configuración del logger
const logger = winston.createLogger({
  level: process.env.LOG_LEVEL || 'info',
  format: winston.format.combine(
    winston.format.timestamp(),
    winston.format.json()
  ),
  defaultMeta: { service: 'opensky-consumer' },
  transports: [
    new winston.transports.Console({
      format: winston.format.combine(
        winston.format.colorize(),
        winston.format.simple()
      )
    })
  ]
});

// Gestión de señales y cierre graceful
process.on('SIGTERM', gracefulShutdown);
process.on('SIGINT', gracefulShutdown);

// Manejo de errores no capturados
process.on('uncaughtException', (error) => {
  logger.error(`Error no capturado: ${error.message}`, { stack: error.stack });
  healthService?.setHealth(false);

  setTimeout(() => {
    gracefulShutdown().then(() => process.exit(1));
  }, 1000);
});

process.on('unhandledRejection', (reason, promise) => {
  logger.error(`Promesa rechazada no manejada: ${reason}`, { reason });
});

/**
 * Servicio de salud para monitoreo de la aplicación
 */
class HealthService {
  constructor(logger, port = 8080) {
    this.logger = logger;
    this.port = port;
    this.server = null;
    this.isHealthy = true;
    this.statusFile = process.env.HEALTH_STATUS_FILE || '/app/health/status';
    this.startTime = Date.now();
    this.processingService = null;
  }

  setProcessingService(service) {
    this.processingService = service;
  }

  start() {
    this.server = http.createServer((req, res) => {
      if (req.url === '/health' || req.url === '/health/status') {
        if (this.isHealthy) {
          res.statusCode = 200;
          res.end('OK');
        } else {
          res.statusCode = 503;
          res.end('Service Unavailable');
        }
      } else if (req.url === '/metrics') {
        const uptime = Math.floor((Date.now() - this.startTime) / 1000);
        const stats = this.processingService?.getStats() || {};
        res.statusCode = 200;
        res.setHeader('Content-Type', 'text/plain');
        res.end(`# HELP process_uptime_seconds The uptime of the Node.js process in seconds
# TYPE process_uptime_seconds counter
process_uptime_seconds ${uptime}
# HELP messages_processed_total Total number of messages processed
# TYPE messages_processed_total counter
messages_processed_total ${stats.messagesProcessed || 0}
# HELP current_batch_size Current batch buffer size
# TYPE current_batch_size gauge
current_batch_size ${stats.currentBatchSize || 0}
`);
      } else {
        res.statusCode = 404;
        res.end('Not Found');
      }
    });

    this.server.listen(this.port, () => {
      this.logger.info(`Servidor de salud escuchando en el puerto ${this.port}`);
    });

    this.updateStatusFile();
  }

  stop() {
    if (this.server) {
      this.server.close();
      this.server = null;
      this.logger.info('Servidor de salud detenido');
    }
  }

  setHealth(isHealthy) {
    this.isHealthy = isHealthy;
    this.updateStatusFile();
  }

  updateStatusFile() {
    try {
      const dir = path.dirname(this.statusFile);
      if (!fs.existsSync(dir)) {
        fs.mkdirSync(dir, { recursive: true });
      }

      fs.writeFileSync(this.statusFile, this.isHealthy ? 'OK' : 'ERROR');
    } catch (error) {
      this.logger.error(`Error al actualizar archivo de estado: ${error.message}`);
    }
  }
}

// Variables globales para gestionar el cierre
let processingService;
let consoleInterface;
let healthService;
let shutdownInProgress = false;

/**
 * Función principal
 */
async function main() {
  try {
    logger.info('Iniciando consumidor de OpenSky');

    // Iniciar servicio de salud
    healthService = new HealthService(logger, 8080);
    healthService.start();

    // Crear adaptadores
    const kafkaAdapter = new KafkaConsumerAdapter(undefined, logger);
    const repositoryAdapter = new ConsoleRepositoryAdapter(logger);

    // Crear servicio
    processingService = new FlightDataProcessingService(kafkaAdapter, repositoryAdapter, logger);

    // Configurar el servicio de salud con el servicio de procesamiento
    healthService.setProcessingService(processingService);

    // Iniciar procesamiento
    try {
      await processingService.start();
    } catch (error) {
      logger.error(`Error al iniciar procesamiento: ${error.message}`);
      healthService.setHealth(false);
      throw error;
    }

    // Iniciar interfaz de consola
    consoleInterface = new ConsoleInterface(processingService, logger);
    consoleInterface.start();

    logger.info('Consumidor iniciado correctamente');
  } catch (error) {
    logger.error(`Error al iniciar el consumidor: ${error.message}`, { stack: error.stack });
    healthService?.setHealth(false);
    await gracefulShutdown();
    process.exit(1);
  }
}

/**
 * Realiza un cierre controlado de la aplicación
 */
async function gracefulShutdown() {
  if (shutdownInProgress) return;
  shutdownInProgress = true;

  logger.info('Cerrando aplicación...');

  if (healthService) {
    healthService.setHealth(false);
  }

  if (consoleInterface) {
    logger.info('Deteniendo interfaz de consola...');
    consoleInterface.stop();
  }

  if (processingService) {
    logger.info('Deteniendo servicio de procesamiento...');
    try {
      await processingService.stop();
    } catch (error) {
      logger.error(`Error al detener el servicio de procesamiento: ${error.message}`);
    }
  }

  if (healthService) {
    logger.info('Deteniendo servicio de salud...');
    healthService.stop();
  }

  logger.info('Aplicación cerrada correctamente');
}

// Iniciar la aplicación
main().catch(error => {
  logger.error(`Error fatal en la aplicación: ${error.message}`);
  process.exit(1);
});