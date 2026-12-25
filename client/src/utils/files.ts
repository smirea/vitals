export function readAsDataUrl(blob: Blob, label: string) {
	return new Promise<string>((resolve, reject) => {
		const reader = new FileReader();
		reader.onload = () => {
			if (typeof reader.result !== 'string') {
				reject(new Error(`Unable to read ${label}.`));
				return;
			}

			resolve(reader.result);
		};
		reader.onerror = () => reject(reader.error ?? new Error(`Unable to read ${label}.`));
		reader.readAsDataURL(blob);
	});
}

export async function readAsBase64(blob: Blob, label: string) {
	const [, base64] = (await readAsDataUrl(blob, label)).split(',', 2);
	if (!base64) {
		throw new Error(`Failed to encode ${label}.`);
	}

	return base64;
}
