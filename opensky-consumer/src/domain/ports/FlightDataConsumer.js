// src/domain/ports/FlightDataConsumer.js
/**
 * Puerto para el consumo de datos de vuelos
 * Define el contrato que deben implementar los adaptadores
 * que consumen datos de vuelos
 */
export class FlightDataConsumer {
  /**
   * Conecta con la fuente de datos
   * @returns {Promise<void>}
   */
  async connect() {
    throw new Error('FlightDataConsumer.connect debe ser implementado');
  }
  
  /**
   * Desconecta de la fuente de datos
   * @returns {Promise<void>}
   */
  async disconnect() {
    throw new Error('FlightDataConsumer.disconnect debe ser implementado');
  }
  
  /**
   * Suscribe a la recepción de mensajes
   * @param {Function} messageHandler - Función que procesa los mensajes recibidos
   * @returns {Promise<void>}
   */
  async subscribe(messageHandler) {
    throw new Error('FlightDataConsumer.subscribe debe ser implementado');
  }
}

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