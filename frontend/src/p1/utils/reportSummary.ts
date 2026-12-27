export interface ReportAnomalyRow {
  recordId: string;
  expected: string;
  actual: string;
  difference: string;
  direction: string;
  evidenceRef: string;
}

export interface ParsedReportSummary {
  threshold: number | null;
  thresholdSource: string | null;
  rule: string;
  scannedCount: number | null;
  anomalyCount: number | null;
  evidenceRef: string | null;
  anomalies: ReportAnomalyRow[];
  filenameHint?: string;
}

export function parseReportSummary(markdown: string, evidenceRefFallback?: string | null): ParsedReportSummary {
  const thresholdMatch = markdown.match(/^-\s*threshold:\s*(-?\d+)\s*$/m);
  const sourceMatch = markdown.match(/^-\s*thresholdSource:\s*(\S+)\s*$/m);
  const scannedMatch = markdown.match(/^-\s*扫描总数:\s*(\d+)\s*条/m);
  const anomalyMatch = markdown.match(/^-\s*异常总数:\s*(\d+)\s*条/m);
  const evidenceMatch = markdown.match(/^-\s*evidenceRef:\s*(.+?)\s*$/m);

  const anomalies: ReportAnomalyRow[] = [];
  for (const line of markdown.split(/\r?\n/)) {
    if (!line.startsWith('|')) {
      continue;
    }
    const cells = line.split('|').slice(1, -1).map(cell => cell.trim());
    if (cells.length < 5 || cells[0] === '记录 ID' || /^-+$/.test(cells[0].replace(/[\s:-]/g, '')) && cells[0].includes('-')) {
      continue;
    }
    if (cells[0] === '' || cells[0].includes('---')) {
      continue;
    }
    anomalies.push({
      recordId: cells[0],
      expected: cells[1],
      actual: cells[2],
      difference: cells[3],
      direction: cells[4],
      evidenceRef: evidenceMatch?.[1] ?? evidenceRefFallback ?? '服务端核对证据'
    });
  }

  return {
    threshold: thresholdMatch ? Number(thresholdMatch[1]) : null,
    thresholdSource: sourceMatch ? sourceMatch[1] : null,
    rule: 'abs(actual - expected) > threshold',
    scannedCount: scannedMatch ? Number(scannedMatch[1]) : null,
    anomalyCount: anomalyMatch ? Number(anomalyMatch[1]) : null,
    evidenceRef: evidenceMatch ? evidenceMatch[1] : evidenceRefFallback ?? null,
    anomalies
  };
}

export function thresholdSourceLabel(source: string | null | undefined): string {
  switch (source) {
    case 'EXPLICIT_INPUT':
      return '创建时显式指定';
    case 'CONFIRMED_INTERACTION':
      return '用户交互确认';
    default:
      return source || '待确认';
  }
}
