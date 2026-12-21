/** What a filter answers on a collection: the sorted `_id`s, or `ERR<code>` when it is refused. */
export async function outcomeOf(
  collection: { find(filter: never): { sort(s: never): { toArray(): Promise<unknown[]> } } },
  filter: Record<string, unknown>
): Promise<Array<string | number> | string> {
  try {
    const rows = await collection
      .find(filter as never)
      .sort({ _id: 1 } as never)
      .toArray();
    return rows.map((r) => (r as { _id: string | number })._id);
  } catch (e) {
    return `ERR${(e as { code?: number }).code ?? ''}`;
  }
}
