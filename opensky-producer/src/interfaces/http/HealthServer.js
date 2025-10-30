// src/infrastructure/adapters/HealthService.js
import http from 'http';
import fs from 'fs';
import path from 'path';

/**
 * Servicio de salud para monitoreo de la aplicación
 */
export class HealthService {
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