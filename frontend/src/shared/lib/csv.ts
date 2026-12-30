/** RFC 4180 quoting plus spreadsheet formula protection for untrusted cells. */
export function csvCell(value: string | number | null | undefined): string {
  const text = value === null || value === undefined ? "" : String(value);
  const leadingTrimmed = [...text].findIndex(
    (character) => character.charCodeAt(0) > 32 && character.trim() !== "",
  );
  const safe =
    (leadingTrimmed >= 0 && "=+-@".includes(text[leadingTrimmed])) ||
    /^[\t\r\n]/.test(text)
      ? `'${text}`
      : text;
  return `"${safe.replace(/"/g, '""')}"`;
}
export function csvDocument(
  rows: readonly (readonly (string | number | null | undefined)[])[],
): string {
  return `\uFEFF${rows.map((row) => row.map(csvCell).join(",")).join("\r\n")}\r\n`;
}
export function downloadCsv(filename: string, content: string): void {
  downloadFile(filename, content, "text/csv;charset=utf-8");
}
export function downloadFile(
  filename: string,
  content: string,
  type: string,
): void {
  const url = URL.createObjectURL(new Blob([content], { type }));
  const link = document.createElement("a");
  link.href = url;
  link.download = filename;
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 0);
}
