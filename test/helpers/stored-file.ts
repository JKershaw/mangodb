/**
 * Read a collection file the way a person with `jq` would, without going through
 * `src/collection-file.ts`, so a test can check what that module wrote.
 *
 * NDJSON: the document lines of every committed part, ignoring the header and the
 * frame lines (`[...]`). Legacy: the JSON array. Documents come back in their
 * stored (Extended JSON) form, not deserialized.
 */
import { readFile } from 'node:fs/promises';

export type StoredDoc = Record<string, unknown>;

export function parseStoredFile(text: string): { format: 'legacy' | 'ndjson'; docs: StoredDoc[] } {
  if (text.trimStart().startsWith('[')) {
    return { format: 'legacy', docs: JSON.parse(text) as StoredDoc[] };
  }
  const docs: StoredDoc[] = [];
  const lines = text.split('\n');
  for (const [i, line] of lines.entries()) {
    if (i === 0 || line === '') continue; // the header, and the empty string after the last newline
    if (line.startsWith('{')) docs.push(JSON.parse(line) as StoredDoc);
  }
  return { format: 'ndjson', docs };
}

export async function readStoredFile(path: string): Promise<StoredDoc[]> {
  return parseStoredFile(await readFile(path, 'utf8')).docs;
}

/** The lines of a collection file, without the empty string after the last newline. */
export async function readStoredLines(path: string): Promise<string[]> {
  const text = await readFile(path, 'utf8');
  const lines = text.split('\n');
  if (lines[lines.length - 1] === '') lines.pop();
  return lines;
}
