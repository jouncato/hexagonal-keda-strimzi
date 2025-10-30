// src/application/services/FlightDataService.js
import { FlightState } from '../../domain/entities/FlightState.js';

/**
 * Servicio que orquesta la obtención y publicación de datos de vuelos
 * Con manejo mejorado de errores y backoff
 */
export class FlightDataService {
  /**
   * @param {import('../../domain/ports/FlightDataProvider').FlightDataProvider} flightDataProvider
   * @param {import('../../domain/ports/FlightDataPublisher').FlightDataPublisher} flightDataPublisher
   * @param {Object} logger - Logger para registrar eventos
   */
  constructor(flightDataProvider, flightDataPublisher, logger) {
    this.flightDataProvider = flightDataProvider;
    this.flightDataPublisher = flightDataPublisher;
    this.logger = logger;
    this.topic = process.env.KAFKA_FLIGHT_TOPIC || 'flight-states';
    
    this.lastSuccessfulFetch = 0;
    this.consecutiveFailures = 0;
    this.maxConsecutiveFailures = parseInt(process.env.MAX_CONSECUTIVE_FAILURES || '5', 10);
    this.inBackoffMode = false;
  }

  /**
   * Procesa y publica los datos actuales de vuelos
   * @returns {Promise<number>} Número de estados de vuelo procesados
   */
  async processAndPublishFlightData() {
    try {
      // Verificar si estamos en modo de backoff
      if (this.inBackoffMode) {
        this.logger.info('Omitiendo esta ejecución debido a modo de backoff activo');
        return 0;
      }
      
      // Obtener datos de la API
      let options = {};
      
      // Si hay configuración de límites geográficos, aplicarla
      const config = this.flightDataProvider.config;
      if (config && config.bounds && config.bounds.enabled) {
        options = {
          lamin: config.bounds.lamin,
          lomin: config.bounds.lomin,
          lamax: config.bounds.lamax,
          lomax: config.bounds.lomax
        };
        this.logger.debug('Aplicando filtros geográficos a la consulta', options);
      }
      
      const { timestamp, states } = await this.flightDataProvider.getFlightStates(options);
      
      // Resetear contadores de error tras éxito
      this.consecutiveFailures = 0;
      this.lastSuccessfulFetch = Date.now();
      this.inBackoffMode = false;
      
      if (!states || states.length === 0) {
        this.logger.info('No se encontraron estados de vuelo para procesar');
        return 0;
      }

      this.logger.info(`Procesando ${states.length} estados de vuelos con timestamp ${timestamp}`);

      // Convertir datos brutos a entidades de dominio
      const flightStates = states.map(stateArray => FlightState.fromOpenSkyArray(stateArray))
        .filter(flightState => flightState.hasValidPosition());

      // Publicar cada estado como un mensaje individual para mejor paralelización en el consumidor
      const publishPromises = flightStates.map(async (flightState) => {
        try {
          await this.flightDataPublisher.publish(
            this.topic,
            {
              key: flightState.icao24,
              value: JSON.stringify(flightState.toJSON()),
              headers: {
                source: 'opensky-api',
                timestamp: `${timestamp}`
              }
            }
          );
        } catch (error) {
          this.logger.error(`Error al publicar vuelo ${flightState.icao24}: ${error.message}`);
        }
      });

      await Promise.all(publishPromises);
      
      this.logger.info(`Publicados ${flightStates.length} estados de vuelo en Kafka`);
      return flightStates.length;
    } catch (error) {
      this.consecutiveFailures++;
      this.logger.error(`Error al procesar datos de vuelo: ${error.message}`);
      
      // Si el error menciona límite de tasa o ocurren muchos errores consecutivos
      if (error.message.includes('Límite de tasa') || 
          error.message.includes('rate limit') ||
          error.message.includes('429') ||
          this.consecutiveFailures >= this.maxConsecutiveFailures) {
        
        // Activar modo backoff
        this.inBackoffMode = true;
        
        // Calcular tiempo de backoff basado en el número de fallos consecutivos
        const backoffMinutes = Math.min(5 * Math.pow(2, this.consecutiveFailures - 1), 60);
        
        this.logger.warn(`Activando modo backoff por ${backoffMinutes} minutos debido a errores consecutivos`);
        
        // Programar la desactivación del modo backoff
        setTimeout(() => {
          this.logger.info('Desactivando modo backoff');
          this.inBackoffMode = false;
        }, backoffMinutes * 60 * 1000);
      }
      
      throw error;
    }
  }

  /**
   * Conecta con el sistema de mensajería
   * @returns {Promise<void>}
   */
  async connect() {
    await this.flightDataPublisher.connect();
    this.logger.info('Conectado al sistema de mensajería');
  }

  /**
   * Desconecta del sistema de mensajería
   * @returns {Promise<void>}
   */
  async disconnect() {
    await this.flightDataPublisher.disconnect();
    this.logger.info('Desconectado del sistema de mensajería');
  }
}