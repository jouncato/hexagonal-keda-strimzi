// index.js
import 'dotenv/config';
import winston from 'winston';
import cron from 'node-cron';
import http from 'http';
import fs from 'fs';
import path from 'path';
import { OpenSkyApiAdapter } from './src/infrastructure/adapters/OpenSkyApiAdapter.js';
import { KafkaProducerAdapter } from './src/infrastructure/adapters/KafkaProducerAdapter.js';
import { FlightDataService } from './src/application/services/FlightDataService.js';
import { openSkyConfig } from './src/infrastructure/config/api.js';

// Configuración del logger
const logger = winston.createLogger({
  level: process.env.LOG_LEVEL || 'info',
  format: winston.format.combine(
    winston.format.timestamp(),
    winston.format.json()
  ),
  defaultMeta: { service: 'opensky-producer' },
  transports: [
    new winston.transports.Console({
      format: winston.format.combine(
        winston.format.colorize(),
        winston.format.simple()
      )
    })
  ]
});

// Mostrar información sobre la memoria configurada
const memoryLimit = process.env.NODE_OPTIONS?.match(/--max-old-space-size=(\d+)/)?.[1] || 'default';
logger.info(`Iniciando con límite de memoria: ${memoryLimit} MB`);

// Gestión de señales y cierre graceful
process.on('SIGTERM', gracefulShutdown);
process.on('SIGINT', gracefulShutdown);

// Manejo de errores no capturados
process.on('uncaughtException', (error) => {
  logger.error(`Error no capturado: ${error.message}`, { stack: error.stack });
  healthService?.setHealth(false);
  
  // Cerrar la aplicación de forma controlada
  setTimeout(() => {
    gracefulShutdown().then(() => process.exit(1));
  }, 1000);
});

process.on('unhandledRejection', (reason, promise) => {
  logger.error(`Promesa rechazada no manejada: ${reason}`, { reason });
  // No salimos para permitir que la aplicación continúe
});

/**
 * Servicio de salud para monitoreo de la aplicación
 */
class HealthService {
  /**
   * @param {Object} logger - Logger para registrar eventos
   * @param {number} port - Puerto para el servidor HTTP
   */
  constructor(logger, port = 8080) {
    this.logger = logger;
    this.port = port;
    this.server = null;
    this.isHealthy = true;
    this.statusFile = process.env.HEALTH_STATUS_FILE || '/app/health/status';
    this.startTime = Date.now();
  }

  /**
   * Inicia el servicio de salud
   */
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
        // Endpoint básico para metrics (podría expandirse para Prometheus)
        const uptime = Math.floor((Date.now() - this.startTime) / 1000);
        res.statusCode = 200;
        res.setHeader('Content-Type', 'text/plain');
        res.end(`# HELP process_uptime_seconds The uptime of the Node.js process in seconds\n# TYPE process_uptime_seconds counter\nprocess_uptime_seconds ${uptime}\n`);
      } else {
        res.statusCode = 404;
        res.end('Not Found');
      }
    });

    this.server.listen(this.port, () => {
      this.logger.info(`Servidor de salud escuchando en el puerto ${this.port}`);
    });

    // Actualizar el archivo de estado
    this.updateStatusFile();
  }

  /**
   * Detiene el servicio de salud
   */
  stop() {
    if (this.server) {
      this.server.close();
      this.server = null;
      this.logger.info('Servidor de salud detenido');
    }
  }

  /**
   * Establece el estado de salud
   * @param {boolean} isHealthy - Estado de salud
   */
  setHealth(isHealthy) {
    this.isHealthy = isHealthy;
    this.updateStatusFile();
  }

  /**
   * Actualiza el archivo de estado
   */
  updateStatusFile() {
    try {
      // Asegurar que el directorio existe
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

/**
 * Programador de tareas para la obtención y publicación periódica de datos de vuelo
 * Con manejo mejorado de errores y backoff dinámico
 */
class FlightDataScheduler {
  /**
   * @param {import('./src/application/services/FlightDataService').FlightDataService} flightDataService - Servicio de datos de vuelo
   * @param {Object} logger - Logger para registrar eventos
   * @param {number} intervalMs - Intervalo de ejecución en milisegundos
   */
  constructor(flightDataService, logger, intervalMs = 60000) {
    this.flightDataService = flightDataService;
    this.logger = logger;
    this.baseIntervalMs = Math.max(10000, intervalMs); // Mínimo 10 segundos (ajustado para OpenSky)
    this.currentIntervalMs = this.baseIntervalMs;
    this.isRunning = false;
    this.taskRunning = false;
    this.scheduledTask = null;
    this.timeoutId = null;
    this.consecutiveErrors = 0;
    this.lastExecutionTime = 0;
    // Tiempo máximo entre solicitudes (5 minutos en modo de backoff severo)
    this.maxIntervalMs = 300000;
    this.usingDynamicScheduling = process.env.USE_DYNAMIC_SCHEDULING !== 'false';
  }

  /**
   * Inicia el programador de tareas
   */
  start() {
    if (this.isRunning) {
      this.logger.warn('El programador ya está en ejecución');
      return;
    }

    this.isRunning = true;
    
    if (this.usingDynamicScheduling) {
      this.logger.info(`Iniciando programador con intervalo adaptativo. Intervalo base: ${this.baseIntervalMs}ms`);
      // Ejecutar inmediatamente la primera vez con un pequeño retraso
      this.scheduleNextExecution(3000);
    } else {
      // Usar el método basado en cron original
      this.startCronBasedScheduler();
    }
  }

  /**
   * Inicia el programador basado en cron (método original)
   */
  startCronBasedScheduler() {
    // Convertir el intervalo en ms a una expresión cron segura
    let cronExpression;
    try {
      // Asegurar que el intervalo es un número positivo válido
      const seconds = Math.max(10, Math.floor(this.baseIntervalMs / 1000));
      
      cronExpression = seconds < 60 
        ? `*/${seconds} * * * * *` // Si es menos de un minuto, usar expresión por segundos
        : `0 */${Math.floor(seconds / 60)} * * * *`; // Si es más de un minuto, usar expresión por minutos
      
      this.logger.info(`Iniciando programador con expresión cron: ${cronExpression}`);
    } catch (error) {
      this.logger.error(`Error al calcular expresión cron, usando valor por defecto: ${error.message}`);
      cronExpression = '*/10 * * * * *'; // Cada 10 segundos por defecto
    }

    // Validar que la expresión cron es correcta
    if (!cron.validate(cronExpression)) {
      this.logger.error(`Expresión cron inválida: ${cronExpression}, usando valor por defecto`);
      cronExpression = '*/10 * * * * *';
    }

    try {
      this.scheduledTask = cron.schedule(cronExpression, async () => {
        await this.executeTask();
      });
      
      this.logger.info('Programador basado en cron iniciado');
    } catch (error) {
      this.logger.error(`Error al iniciar programador: ${error.message}`);
      throw error;
    }
  }

  /**
   * Programa la próxima ejecución con un intervalo específico
   * @param {number} delayMs - Tiempo de espera en ms hasta la próxima ejecución
   */
  scheduleNextExecution(delayMs) {
    if (!this.isRunning) return;
    
    this.logger.debug(`Programando próxima ejecución en ${delayMs}ms`);
    
    this.timeoutId = setTimeout(async () => {
      await this.executeTask();
      
      // Calcular próximo intervalo basado en éxito/error
      let nextInterval = this.calculateNextInterval();
      
      // Programar siguiente ejecución
      this.scheduleNextExecution(nextInterval);
    }, delayMs);
  }

  /**
   * Calcula el intervalo para la próxima ejecución basado en los resultados previos
   * @returns {number} Intervalo en ms
   */
  calculateNextInterval() {
    // Intervalo base por defecto
    let interval = this.baseIntervalMs;
    
    // Si hubo errores recientes, aumentar el intervalo
    if (this.consecutiveErrors > 0) {
      // Backoff exponencial: duplicar el tiempo por cada error, hasta un máximo
      const backoffFactor = Math.min(Math.pow(2, this.consecutiveErrors), 16);
      interval = Math.min(this.baseIntervalMs * backoffFactor, this.maxIntervalMs);
      
      this.logger.info(`Ajustando intervalo a ${interval}ms debido a ${this.consecutiveErrors} errores consecutivos`);
    }
    
    // Añadir algo de jitter (±10%) para evitar sincronización indeseada
    const jitterFactor = 0.9 + (Math.random() * 0.2); // Entre 0.9 y 1.1
    interval = Math.floor(interval * jitterFactor);
    
    this.currentIntervalMs = interval;
    return interval;
  }

  /**
   * Detiene el programador de tareas
   */
  stop() {
    if (!this.isRunning) {
      this.logger.warn('El programador no está en ejecución');
      return;
    }

    if (this.scheduledTask) {
      this.scheduledTask.stop();
      this.scheduledTask = null;
    }

    if (this.timeoutId) {
      clearTimeout(this.timeoutId);
      this.timeoutId = null;
    }

    this.isRunning = false;
    this.logger.info('Programador detenido');
  }

  /**
   * Ejecuta la tarea programada
   */
  async executeTask() {
    // Evitar ejecuciones concurrentes
    if (this.taskRunning) {
      this.logger.warn('Omitiendo ejecución porque la tarea anterior aún está en curso');
      return;
    }

    // Controlar frecuencia mínima de ejecución
    const now = Date.now();
    const timeSinceLastExecution = now - this.lastExecutionTime;
    // Para OpenSky API: Mínimo 10 segundos entre solicitudes para usuarios anónimos
    const minInterval = 10000;
    
    if (timeSinceLastExecution < minInterval) {
      this.logger.warn(`Ejecución demasiado frecuente (${timeSinceLastExecution}ms). Mínimo ${minInterval}ms entre ejecuciones`);
      return;
    }
    
    this.lastExecutionTime = now;
    this.taskRunning = true;

    try {
      this.logger.info('Ejecutando tarea programada: obtención y publicación de datos de vuelo');
      const count = await this.flightDataService.processAndPublishFlightData();
      this.logger.info(`Tarea completada. Procesados ${count} estados de vuelo`);
      
      // Resetear contador de errores tras éxito
      this.consecutiveErrors = 0;
    } catch (error) {
      this.consecutiveErrors++;
      
      // Verificar si el error está relacionado con rate limiting (429)
      const isRateLimitError = error.message.includes('429') || 
                              error.message.includes('rate limit') || 
                              error.message.includes('Too many requests');
                              
      if (isRateLimitError) {
        this.logger.error(`Error de límite de tasa (intento ${this.consecutiveErrors}): ${error.message}`);
      } else {
        this.logger.error(`Error al ejecutar tarea programada (intento ${this.consecutiveErrors}): ${error.message}`);
      }
      
      // Actualizar estado de salud si hay muchos errores consecutivos
      if (this.consecutiveErrors >= 5) {
        healthService?.setHealth(false);
      }
    } finally {
      this.taskRunning = false;
    }
  }
}

// Variables globales para gestionar el cierre
let flightDataService;
let scheduler;
let healthService;
let shutdownInProgress = false;

/**
 * Función principal
 */
async function main() {
  try {
    logger.info('Iniciando productor de OpenSky');
    
    // Iniciar servicio de salud
    healthService = new HealthService(logger, 8080);
    healthService.start();

    // Crear adaptadores
    const openSkyAdapter = new OpenSkyApiAdapter(openSkyConfig, logger);
    const kafkaAdapter = new KafkaProducerAdapter(undefined, logger);

    // Crear servicio
    flightDataService = new FlightDataService(openSkyAdapter, kafkaAdapter, logger);
    
    // Conectar a Kafka
    try {
      await flightDataService.connect();
    } catch (error) {
      logger.error(`Error al conectar a Kafka: ${error.message}`);
      healthService.setHealth(false);
      // Continuamos de todas formas, se reintentará en cada llamada a processAndPublishFlightData
    }
    
    // Crear y arrancar el programador con intervalo ajustado para OpenSky API
    // Usar 60000 ms (60 segundos) como valor predeterminado para respetar los límites de la API de OpenSky
    const intervalMs = parseInt(process.env.OPENSKY_REQUEST_INTERVAL || '60000', 10);
    scheduler = new FlightDataScheduler(flightDataService, logger, intervalMs);
    scheduler.start();
    
    logger.info('Productor iniciado correctamente');
  } catch (error) {
    logger.error(`Error al iniciar el productor: ${error.message}`, { stack: error.stack });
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
  
  if (scheduler) {
    logger.info('Deteniendo programador...');
    scheduler.stop();
  }
  
  if (flightDataService) {
    logger.info('Desconectando de Kafka...');
    try {
      await flightDataService.disconnect();
    } catch (error) {
      logger.error(`Error al desconectar de Kafka: ${error.message}`);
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
  logger.error(`Error fatal en la aplicación: ${error.message}`, { stack: error.stack });
  healthService?.setHealth(false);
  process.exit(1);
});