import { formatDistanceToNow, parseISO } from 'date-fns';

export function formatRelativeDate(value: string) {
	try {
		return formatDistanceToNow(parseISO(value), { addSuffix: true });
	} catch {
		return value;
	}
}
