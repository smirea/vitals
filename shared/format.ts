export function formatNumber(value: number) {
	return Number.isInteger(value) ? String(value) : Number(value.toFixed(4)).toString();
}

export function formatValue(valueText: string | null, valueNumeric: number | null) {
	const text = valueText?.trim() ?? '';
	if (text) {
		return text;
	}
	return valueNumeric === null ? '' : formatNumber(valueNumeric);
}

export function formatRange(rangeMin: number | null, rangeMax: number | null) {
	if (rangeMin !== null && rangeMax !== null) {
		return `${formatNumber(rangeMin)} - ${formatNumber(rangeMax)}`;
	}
	if (rangeMin !== null) {
		return `>= ${formatNumber(rangeMin)}`;
	}
	if (rangeMax !== null) {
		return `<= ${formatNumber(rangeMax)}`;
	}
	return '';
}

export function formatServing(value?: string | null, unit?: string | null) {
	return [value?.trim(), unit?.trim()].filter(Boolean).join(' ');
}

export function formatCsvRow(values: string[]) {
	return values.map(formatCsvCell).join(',');
}

function formatCsvCell(value: string) {
	if (!/[",\n\r]/.test(value)) {
		return value;
	}

	return `"${value.replaceAll('"', '""')}"`;
}
