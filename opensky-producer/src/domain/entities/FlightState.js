// src/domain/entities/FlightState.js
/**
 * Entidad que representa el estado de un vuelo
 * Basado en la estructura de la API de OpenSky
 */
export class FlightState {
  constructor({
    icao24,
    callsign,
    originCountry,
    timePosition,
    lastContact,
    longitude,
    latitude,
    baroAltitude,
    onGround,
    velocity,
    trueTrack,
    verticalRate,
    sensors,
    geoAltitude,
    squawk,
    spi,
    positionSource,
    category
  }) {
    this.icao24 = icao24;
    this.callsign = callsign ? callsign.trim() : null;
    this.originCountry = originCountry;
    this.timePosition = timePosition;
    this.lastContact = lastContact;
    this.longitude = longitude;
    this.latitude = latitude;
    this.baroAltitude = baroAltitude;
    this.onGround = onGround;
    this.velocity = velocity;
    this.trueTrack = trueTrack;
    this.verticalRate = verticalRate;
    this.sensors = sensors;
    this.geoAltitude = geoAltitude;
    this.squawk = squawk;
    this.spi = spi;
    this.positionSource = positionSource;
    this.category = category;
    
    // Añade timestamp de procesamiento local
    this.processedAt = Date.now();
  }

  /**
   * Valida si el estado del vuelo tiene datos de posición válidos
   * @returns {boolean}
   */
  hasValidPosition() {
    return this.longitude !== null && 
           this.latitude !== null && 
           this.timePosition !== null;
  }

  /**
   * Convierte la entidad a formato JSON para publicación
   * @returns {Object}
   */
  toJSON() {
    return {
      icao24: this.icao24,
      callsign: this.callsign,
      origin_country: this.originCountry,
      time_position: this.timePosition,
      last_contact: this.lastContact,
      longitude: this.longitude,
      latitude: this.latitude,
      baro_altitude: this.baroAltitude,
      on_ground: this.onGround,
      velocity: this.velocity,
      true_track: this.trueTrack,
      vertical_rate: this.verticalRate,
      sensors: this.sensors,
      geo_altitude: this.geoAltitude,
      squawk: this.squawk,
      spi: this.spi,
      position_source: this.positionSource,
      category: this.category,
      processed_at: this.processedAt
    };
  }

  /**
   * Crea una instancia de FlightState a partir de un array de datos de la API de OpenSky
   * @param {Array} stateArray - Array de 17 elementos con datos de estado de vuelo
   * @returns {FlightState}
   */
  static fromOpenSkyArray(stateArray) {
    return new FlightState({
      icao24: stateArray[0],
      callsign: stateArray[1],
      originCountry: stateArray[2],
      timePosition: stateArray[3],
      lastContact: stateArray[4],
      longitude: stateArray[5],
      latitude: stateArray[6],
      baroAltitude: stateArray[7],
      onGround: stateArray[8],
      velocity: stateArray[9],
      trueTrack: stateArray[10],
      verticalRate: stateArray[11],
      sensors: stateArray[12],
      geoAltitude: stateArray[13],
      squawk: stateArray[14],
      spi: stateArray[15],
      positionSource: stateArray[16],
      category: stateArray[17]
    });
  }
}