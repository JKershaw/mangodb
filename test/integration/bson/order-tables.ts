/** The expected answers of the BSON-order tables, taken from a real MongoDB (MAN-69). */
import { readFileSync } from 'node:fs';

export interface OrderTables {
  server: string;
  kinds: string[];
  filters: Record<string, number[]>;
  sort: Record<string, number[]>;
  minMax: Record<string, string>;
}

export const ORDER_TABLES = JSON.parse(
  readFileSync(new URL('./order-tables.json', import.meta.url), 'utf8')
) as OrderTables;
