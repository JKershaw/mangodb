/**
 * Shared helper functions for aggregation.
 */

/**
 * Get BSON type name for a value (used in error messages).
 */
export function getBSONTypeName(value: unknown): string {
  if (value === null) return 'null';
  if (value === undefined) return 'missing';
  if (Array.isArray(value)) return 'array';
  if (value instanceof Date) return 'date';
  if (typeof value === 'number') {
    // The driver stores a JS number as int32 only when it is an integer in
    // int32 range; any other number is a double.
    return Number.isInteger(value) && value >= -2147483648 && value <= 2147483647
      ? 'int'
      : 'double';
  }
  if (typeof value === 'boolean') return 'bool';
  if (typeof value === 'string') return 'string';
  if (typeof value === 'object') {
    if (value && typeof (value as { toHexString?: unknown }).toHexString === 'function') {
      return 'objectId';
    }
    return 'object';
  }
  return typeof value;
}
