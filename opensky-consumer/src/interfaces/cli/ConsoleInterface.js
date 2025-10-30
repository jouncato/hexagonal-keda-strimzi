// src/interfaces/cli/ConsoleInterface.js
/**
 * Interfaz de línea de comandos para el consumidor
 */
export class ConsoleInterface {
  /**
   * @param {import('../../application/services/FlightDataProcessingService').FlightDataProcessingService} flightDataService
   * @param {Object} logger - Logger para registrar eventos
   */
  constructor(flightDataService, logger) {
    this.flightDataService = flightDataService;
    this.logger = logger;
    this.statsInterval = null;
  }

  /**
   * Inicia la interfaz de línea de comandos
   */
  start() {
    this.logger.info('Iniciando interfaz de consola');
    
    // Mostrar estadísticas periódicamente
    const intervalMs = parseInt(process.env.STATS_INTERVAL_MS || '30000', 10);
    this.statsInterval = setInterval(() => {
      this.showStats();
    }, intervalMs);
    
    // Manejar comandos del usuario
    process.stdin.on('data', (data) => {
      const command = data.toString().trim().toLowerCase();
      this.handleCommand(command);
    });
    
    // Mostrar información de ayuda
    this.showHelp();
  }

  /**
   * Detiene la interfaz de línea de comandos
   */
  stop() {
    if (this.statsInterval) {
      clearInterval(this.statsInterval);
      this.statsInterval = null;
    }
  }

  /**
   * Muestra estadísticas de procesamiento
   */
  showStats() {
    const stats = this.flightDataService.getStats();
    this.logger.info('Estadísticas de procesamiento:', stats);
  }

  /**
   * Muestra información de ayuda
   */
  showHelp() {
    console.log('\n=== Consumidor de datos de vuelos de OpenSky ===');
    console.log('Comandos disponibles:');
    console.log('  stats    - Muestra estadísticas actuales');
    console.log('  help     - Muestra esta ayuda');
    console.log('  exit     - Finaliza la aplicación');
    console.log('===============================================\n');
  }

  /**
   * Maneja un comando del usuario
   * @param {string} command - Comando a manejar
   */
  handleCommand(command) {
    switch (command) {
      case 'stats':
        this.showStats();
        break;
      case 'help':
        this.showHelp();
        break;
      case 'exit':
        this.logger.info('Comando de salida recibido');
        process.emit('SIGINT');
        break;
      default:
        console.log(`Comando desconocido: "${command}". Escribe "help" para ver los comandos disponibles.`);
    }
  }
}