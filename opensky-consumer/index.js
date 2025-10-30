// index.js
import 'dotenv/config';
import winston from 'winston';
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

// Variables globales para gestionar el cierre
let processingService;
let consoleInterface;

/**
 * Función principal
 */
async function main() {
  try {
    logger.info('Iniciando consumidor de OpenSky');

    // Crear adaptadores
    const kafkaAdapter = new KafkaConsumerAdapter(undefined, logger);
    const repositoryAdapter = new ConsoleRepositoryAdapter(logger);

    // Crear servicio
    processingService = new FlightDataProcessingService(kafkaAdapter, repositoryAdapter, logger);
    
    // Iniciar procesamiento
    await processingService.start();
    
    // Iniciar interfaz de consola
    consoleInterface = new ConsoleInterface(processingService, logger);
    consoleInterface.start();
    
    logger.info('Consumidor iniciado correctamente');
  } catch (error) {
    logger.error(`Error al iniciar el consumidor: ${error.message}`);
    await gracefulShutdown();
    process.exit(1);
  }
}

/**
 * Realiza un cierre controlado de la aplicación
 */
async function gracefulShutdown() {
  logger.info('Cerrando aplicación...');
  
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
  
  logger.info('Aplicación cerrada correctamente');
  process.exit(0);
}

// Iniciar la aplicación
main().catch(error => {
  logger.error(`Error fatal en la aplicación: ${error.message}`);
  process.exit(1);
});