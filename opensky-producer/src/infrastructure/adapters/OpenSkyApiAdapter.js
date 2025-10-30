// src/infrastructure/adapters/OpenSkyApiAdapter.js
import axios from 'axios';
import { FlightDataProvider } from '../../domain/ports/FlightDataProvider.js';
import { openSkyConfig } from '../config/api.js';

/**
 * Adaptador para la API de OpenSky con manejo mejorado de límites de tasa
 * Implementa el puerto FlightDataProvider
 */
export class OpenSkyApiAdapter extends FlightDataProvider {
  /**
   * @param {Object} config - Configuración para la API
   * @param {Object} logger - Logger para registrar eventos
   */
  constructor(config = openSkyConfig, logger) {
    super();
    this.config = config;
    this.logger = logger;
    this.lastRequestTime = 0;
    this.consecutiveErrors = 0;
    this.isBackoffActive = false;
    this.backoffEndTime = 0;
    
    this.client = axios.create({
      baseURL: this.config.baseUrl,
      timeout: this.config.timeout,
      auth: this.config.username && this.config.password ? {
        username: this.config.username,
        password: this.config.password
      } : undefined
    });
  }

  /**
   * Espera el tiempo mínimo necesario entre solicitudes
   * @returns {Promise<void>}
   */
  async enforceRateLimit() {
    const now = Date.now();
    // Si estamos en backoff, esperamos hasta que termine
    if (this.isBackoffActive && now < this.backoffEndTime) {
      const waitTime = this.backoffEndTime - now;
      this.logger.info(`En período de backoff, esperando ${waitTime}ms adicionales`);
      await new Promise(resolve => setTimeout(resolve, waitTime));
      this.isBackoffActive = false;
      return;
    }

    // Aplicar límite de tasa normal
    // Para usuarios anónimos: máximo 1 solicitud cada 10 segundos
    // Para usuarios autenticados: máximo 1 solicitud cada 5 segundos
    const minInterval = this.config.username ? 5000 : 10000;
    const timeSinceLastRequest = now - this.lastRequestTime;
    
    if (timeSinceLastRequest < minInterval) {
      const waitTime = minInterval - timeSinceLastRequest;
      this.logger.debug(`Respetando límite de tasa, esperando ${waitTime}ms`);
      await new Promise(resolve => setTimeout(resolve, waitTime));
    }
    
    this.lastRequestTime = Date.now();
  }

  /**
   * Maneja el backoff exponencial cuando se recibe error 429
   */
  applyBackoff() {
    this.consecutiveErrors++;
    
    // Backoff exponencial con jitter
    // Base: 30 segundos, máximo: 5 minutos
    const baseBackoff = 30000; // 30 segundos
    const maxBackoff = 300000; // 5 minutos
    const jitter = Math.random() * 5000; // Añadir hasta 5 segundos de aleatoriedad
    
    const backoffTime = Math.min(
      baseBackoff * Math.pow(2, this.consecutiveErrors - 1) + jitter, 
      maxBackoff
    );
    
    this.isBackoffActive = true;
    this.backoffEndTime = Date.now() + backoffTime;
    
    this.logger.warn(`Error 429 recibido. Aplicando backoff de ${Math.round(backoffTime/1000)} segundos.`);
  }

  /**
   * Obtiene los estados actuales de los vuelos
   * @param {Object} options - Opciones para la petición
   * @returns {Promise<{timestamp: number, states: Array}>} Datos de estados de vuelos
   */
  async getFlightStates(options = {}) {
    // Si no tenemos usuario/contraseña, validamos si podemos consultar
    if (!this.config.username || !this.config.password) {
      await this.enforceRateLimit();
    }
    
    const maxRetries = this.config.maxRetries || 3;
    let retryCount = 0;
    
    while (retryCount < maxRetries) {
      try {
        // Preparar los parámetros de la petición
        const params = {};
        
        // Añadir parámetros opcionales si están definidos
        if (options.time) params.time = options.time;
        if (options.icao24) params.icao24 = options.icao24;
        
        // Añadir límites geográficos si están habilitados
        if (this.config.bounds && this.config.bounds.enabled) {
          params.lamin = options.lamin || this.config.bounds.lamin;
          params.lomin = options.lomin || this.config.bounds.lomin;
          params.lamax = options.lamax || this.config.bounds.lamax;
          params.lomax = options.lomax || this.config.bounds.lomax;
        } else {
          // Si se proporcionan límites en las opciones, usarlos incluso si bounds.enabled es false
          if (options.lamin) params.lamin = options.lamin;
          if (options.lomin) params.lomin = options.lomin;
          if (options.lamax) params.lamax = options.lamax;
          if (options.lomax) params.lomax = options.lomax;
        }
        
        const response = await this.client.get('/states/all', { params });

        // Éxito - resetear contador de errores
        this.consecutiveErrors = 0;

        if (!response.data || !response.data.states) {
          this.logger.warn('API de OpenSky no devolvió estados de vuelo');
          return { timestamp: Date.now() / 1000, states: [] };
        }

        this.logger.info(`Obtenidos ${response.data.states.length} estados de vuelo de OpenSky`);
        return {
          timestamp: response.data.time,
          states: response.data.states
        };
      } catch (error) {
        retryCount++;
        
        if (error.response && error.response.status === 429) {
          this.logger.error(`Error al obtener datos de OpenSky (intento ${retryCount}/${maxRetries}): Request failed with status code 429`);
          
          if (error.response.data) {
            this.logger.error(`Status: 429, Data: ${JSON.stringify(error.response.data)}`);
          }
          
          // Aplicar backoff para error 429
          this.applyBackoff();
          
          // Calcular tiempo de espera para reintento con backoff exponencial
          const waitTime = Math.min(1000 * Math.pow(2, retryCount - 1), 8000);
          this.logger.info(`Esperando ${waitTime}ms antes de reintentar...`);
          await new Promise(resolve => setTimeout(resolve, waitTime));
        } else {
          this.logger.error(`Error al obtener datos de OpenSky (intento ${retryCount}/${maxRetries}): ${error.message}`);
          
          if (error.response) {
            this.logger.error(`Status: ${error.response.status}, Data: ${JSON.stringify(error.response.data)}`);
          }
          
          // Para otros errores, espera más breve
          if (retryCount < maxRetries) {
            const waitTime = 1000 * retryCount;
            this.logger.info(`Esperando ${waitTime}ms antes de reintentar...`);
            await new Promise(resolve => setTimeout(resolve, waitTime));
          }
        }
        
        // Si estamos en el último intento, propagar el error
        if (retryCount >= maxRetries) {
          throw new Error(`Error al obtener datos de vuelo después de ${maxRetries} intentos: ${error.message}`);
        }
      }
    }
  }
}