// src/domain/ports/FlightDataProvider.js
/**
 * Puerto para la obtención de datos de vuelos
 * Define el contrato que deben implementar los adaptadores
 * que proporcionan datos de vuelos
 */
export class FlightDataProvider {
  /**
   * Obtiene los estados actuales de los vuelos
   * @returns {Promise<{timestamp: number, states: Array}>} Datos de estados de vuelos
   */
  async getFlightStates() {
    throw new Error('FlightDataProvider.getFlightStates debe ser implementado');
  }
}