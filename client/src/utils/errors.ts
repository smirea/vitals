export function serializeError(error: unknown): unknown {
	if (typeof error === 'bigint') {
		return error.toString();
	}
	if (typeof error !== 'object' || error === null) {
		return error;
	}

	const output: Record<string, unknown> = {};
	for (const key of Reflect.ownKeys(error)) {
		output[String(key)] = (error as Record<PropertyKey, unknown>)[key];
	}
	if (error instanceof Error) {
		output.name = error.name;
		output.message = error.message;
		output.stack = error.stack;
		output.cause = serializeError(error.cause);
	}

	return output;
}

export function safeJsonStringify(value: unknown) {
	try {
		return JSON.stringify(value, getDebugJsonReplacer(), 2);
	} catch {
		return String(value);
	}
}

function getDebugJsonReplacer() {
	const seen = new WeakSet<object>();
	return (_key: string, value: unknown) => {
		if (typeof value === 'bigint') {
			return value.toString();
		}
		if (value instanceof Error) {
			return serializeError(value);
		}
		if (typeof Response !== 'undefined' && value instanceof Response) {
			return {
				status: value.status,
				statusText: value.statusText,
				url: value.url,
				headers: Object.fromEntries(value.headers.entries()),
			};
		}
		if (typeof Headers !== 'undefined' && value instanceof Headers) {
			return Object.fromEntries(value.entries());
		}
		if (typeof value !== 'object' || value === null) {
			return value;
		}
		if (seen.has(value)) {
			return '[Circular]';
		}
		seen.add(value);
		return value;
	};
}
