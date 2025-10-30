// src/infrastructure/adapters/ConsoleRepositoryAdapter.js
import { FlightDataRepository } from '../../domain/ports/FlightDataRepository.js';

/**
 * Adaptador que muestra los datos en la consola
 * Implementa el puerto FlightDataRepository
 */
export class ConsoleRepositoryAdapter extends FlightDataRepository {
  /**
   * @param {Object} logger - Logger para registrar eventos
   */
  constructor(logger) {
    super();
    this.logger = logger;
  }

  /**
   * Guarda un estado de vuelo mostrándolo en consola
   * @param {import('../../domain/entities/FlightState.js').FlightState} flightState - Estado de vuelo a guardar
   * @returns {Promise<void>}
   */
  async save(flightState) {
    const summary = flightState.getSummary();
    this.logger.info(`Vuelo: ${summary.callsign || summary.icao24} (${summary.country})`, {
      position: summary.position,
      speed: summary.speed,
      onGround: summary.onGround,
      latencyMs: summary.latencyMs
    });
    return Promise.resolve();
  }
  
  /**
   * Guarda múltiples estados de vuelo mostrándolos en consola
   * @param {Array<import('../../domain/entities/FlightState.js').FlightState>} flightStates - Estados de vuelo a guardar
   * @returns {Promise<void>}
   */
  async saveMany(flightStates) {
    this.logger.info(`Procesando lote de ${flightStates.length} estados de vuelo`);
    
    // Agrupamos por país para un resumen más compacto
    const countrySummary = flightStates.reduce((acc, flight) => {
      const country = flight.originCountry || 'Unknown';
      acc[country] = (acc[country] || 0) + 1;
      return acc;
    }, {});
    
    // Calculamos la latencia promedio
    const avgLatency = flightStates.reduce((sum, flight) => sum + (flight.latencyMs || 0), 0) / flightStates.length;
    
    // Mostramos resumen
    this.logger.info('Resumen por país:', countrySummary);
    this.logger.info(`Latencia promedio: ${avgLatency.toFixed(2)}ms`);
    
    // Mostramos algunos detalles de vuelos (limitados para no saturar la consola)
    const sampleSize = Math.min(5, flightStates.length);
    if (sampleSize > 0) {
      this.logger.info(`Muestra de ${sampleSize} vuelos:`);
      for (let i = 0; i < sampleSize; i++) {
        await this.save(flightStates[i]);
      }
    }
    
    return Promise.resolve();
  }
}