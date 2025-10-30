// src/domain/ports/FlightDataRepository.js
/**
 * Puerto para el almacenamiento de datos de vuelos
 * Define el contrato que deben implementar los adaptadores
 * que almacenan datos de vuelos
 */
export class FlightDataRepository {
    /**
     * Guarda un estado de vuelo
     * @param {import('../entities/FlightState.js').FlightState} flightState - Estado de vuelo a guardar
     * @returns {Promise<void>}
     */
    async save(flightState) {
      throw new Error('FlightDataRepository.save debe ser implementado');
    }
    
    /**
     * Guarda múltiples estados de vuelo en una operación
     * @param {Array<import('../entities/FlightState.js').FlightState>} flightStates - Estados de vuelo a guardar
     * @returns {Promise<void>}
     */
    async saveMany(flightStates) {
      throw new Error('FlightDataRepository.saveMany debe ser implementado');
    }
  }