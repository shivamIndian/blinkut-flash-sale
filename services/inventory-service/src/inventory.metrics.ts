import { Counter, Gauge, type Registry } from '@blinkut/observability';

export class InventoryMetrics {
  public readonly reservationsTotal: Counter;
  public readonly soldOutTotal: Counter;
  public readonly confirmedTotal: Counter;
  public readonly releasedTotal: Counter;
  public readonly expiredTotal: Counter;
  public readonly activeReservations: Gauge;
  public readonly oversellCount: Gauge;

  constructor(registry: Registry) {
    this.reservationsTotal = new Counter({
      name: 'inventory_reservations_total',
      help: 'Total reservation attempts by outcome',
      labelNames: ['outcome'],
      registers: [registry],
    });
    this.soldOutTotal = new Counter({
      name: 'inventory_sold_out_total',
      help: 'Total sold-out reservation attempts (409)',
      registers: [registry],
    });
    this.confirmedTotal = new Counter({
      name: 'inventory_confirmed_total',
      help: 'Total confirmed reservations',
      registers: [registry],
    });
    this.releasedTotal = new Counter({
      name: 'inventory_released_total',
      help: 'Total released reservations',
      registers: [registry],
    });
    this.expiredTotal = new Counter({
      name: 'inventory_expired_total',
      help: 'Total expired reservations',
      registers: [registry],
    });
    this.activeReservations = new Gauge({
      name: 'inventory_active_reservations',
      help: 'Current number of active reservations',
      registers: [registry],
    });
    this.oversellCount = new Gauge({
      name: 'inventory_oversell_count',
      help: 'Detected oversell units (must always be 0)',
      registers: [registry],
    });
  }
}
