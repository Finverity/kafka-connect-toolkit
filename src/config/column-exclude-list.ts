/** One `column_exclude_list` entry: a plain `table.column`, no schema and no regular expression. */
export const COLUMN_EXCLUDE_ENTRY_PATTERN = /^([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)$/;

/**
 * Splits a service's `column_exclude_list` into its `table.column` entries.
 * @returns The trimmed, non-empty entries.
 */
export const parseColumnExcludeList = (columnExcludeList: string | undefined): string[] =>
  (columnExcludeList || '')
    .split(',')
    .map((entry) => entry.trim())
    .filter(Boolean);
