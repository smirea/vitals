import { ActivityIndicator } from '@ant-design/react-native';
import { useEffect, useRef, useState, type ComponentProps, type ReactNode } from 'react';
import {
	Animated,
	Easing,
	Modal,
	Pressable,
	ScrollView,
	Text,
	TextInput,
	View,
	useColorScheme,
	useWindowDimensions,
	type ViewStyle,
} from 'react-native';
import { appColors } from '@/src/theme/colors';
import { formStyles, pageStyles } from '@/src/theme/page-styles';

export function BottomSheet({
	visible,
	title,
	onClose,
	children,
	footer,
}: {
	visible: boolean;
	title: string;
	onClose: () => void;
	children: ReactNode;
	footer?: ReactNode;
}) {
	const isDark = useColorScheme() === 'dark';
	const colors = appColors(isDark);
	const { height } = useWindowDimensions();
	const [mounted, setMounted] = useState(visible);
	const animation = useRef(new Animated.Value(visible ? 1 : 0)).current;

	useEffect(() => {
		if (visible) setMounted(true);
	}, [visible]);

	useEffect(() => {
		if (!mounted) return;

		const timing = Animated.timing(animation, {
			toValue: visible ? 1 : 0,
			duration: visible ? 220 : 170,
			easing: visible ? Easing.out(Easing.cubic) : Easing.in(Easing.cubic),
			useNativeDriver: true,
		});

		timing.start(({ finished }) => {
			if (finished && !visible) setMounted(false);
		});

		return () => timing.stop();
	}, [animation, mounted, visible]);

	if (!mounted) return null;

	const backdropOpacity = animation.interpolate({
		inputRange: [0, 1],
		outputRange: [0, 0.38],
	});
	const sheetTranslateY = animation.interpolate({
		inputRange: [0, 1],
		outputRange: [Math.max(height, 1), 0],
	});

	return (
		<Modal visible={mounted} animationType='none' transparent onRequestClose={onClose}>
			<View style={{ flex: 1, justifyContent: 'flex-end' }}>
				<Animated.View
					pointerEvents={visible ? 'auto' : 'none'}
					style={{
						backgroundColor: 'rgb(15, 23, 42)',
						bottom: 0,
						left: 0,
						opacity: backdropOpacity,
						position: 'absolute',
						right: 0,
						top: 0,
					}}
				>
					<Pressable
						accessibilityRole='button'
						accessibilityLabel='Close'
						onPress={onClose}
						style={{ flex: 1 }}
					/>
				</Animated.View>
				<Animated.View
					style={{
						backgroundColor: colors.surface,
						borderTopLeftRadius: 22,
						borderTopRightRadius: 22,
						gap: 14,
						maxHeight: '86%',
						paddingBottom: 18,
						paddingHorizontal: 16,
						paddingTop: 10,
						transform: [{ translateY: sheetTranslateY }],
					}}
				>
					<Pressable accessibilityRole='button' accessibilityLabel='Close' onPress={onClose}>
						<View
							style={{
								alignSelf: 'center',
								backgroundColor: colors.border,
								borderRadius: 999,
								height: 4,
								width: 42,
							}}
						/>
					</Pressable>
					{title.trim() ? (
						<View
							style={{
								alignItems: 'center',
							}}
						>
							<Text
								style={{
									color: colors.text,
									fontSize: 18,
									fontWeight: '800',
								}}
							>
								{title}
							</Text>
						</View>
					) : null}
					<ScrollView
						contentInsetAdjustmentBehavior='automatic'
						keyboardShouldPersistTaps='handled'
						contentContainerStyle={{ gap: 14, paddingBottom: footer ? 4 : 12 }}
					>
						{children}
					</ScrollView>
					{footer ? <View style={{ gap: 10 }}>{footer}</View> : null}
				</Animated.View>
			</View>
		</Modal>
	);
}

export function SectionLabel({ children }: { children: ReactNode }) {
	const isDark = useColorScheme() === 'dark';
	const colors = appColors(isDark);
	return (
		<Text
			style={{
				color: colors.muted,
				fontSize: 12,
				fontWeight: '800',
				textTransform: 'uppercase',
			}}
		>
			{children}
		</Text>
	);
}

export function LoadingScreen({ label }: { label: string }) {
	const colors = appColors(useColorScheme() === 'dark');
	return (
		<View
			style={{
				alignItems: 'center',
				backgroundColor: colors.background,
				flex: 1,
				justifyContent: 'center',
			}}
		>
			<ActivityIndicator animating text={label} />
		</View>
	);
}

export function ErrorPage({ message }: { message: string }) {
	const styles = pageStyles(useColorScheme() === 'dark');
	return (
		<ScrollView contentInsetAdjustmentBehavior='automatic' contentContainerStyle={styles.page}>
			<Text selectable style={styles.errorText}>
				{message}
			</Text>
		</ScrollView>
	);
}

export function Notice({ message, onDismiss }: { message: string | null; onDismiss: () => void }) {
	const colors = appColors(useColorScheme() === 'dark');
	if (!message) return null;

	return (
		<Pressable
			onPress={onDismiss}
			style={{
				backgroundColor: colors.primarySoft,
				borderColor: '#91caff',
				borderRadius: 8,
				borderWidth: 1,
				padding: 10,
			}}
		>
			<Text selectable style={{ color: colors.text, fontSize: 14 }}>
				{message}
			</Text>
		</Pressable>
	);
}

export function SegmentButton({
	label,
	active,
	onPress,
}: {
	label: string;
	active: boolean;
	onPress: () => void;
}) {
	const colors = appColors(useColorScheme() === 'dark');
	return (
		<Pressable
			onPress={onPress}
			style={{
				backgroundColor: active ? colors.primary : 'transparent',
				borderRadius: 7,
				flex: 1,
				paddingVertical: 8,
			}}
		>
			<Text
				style={{
					color: active ? '#fff' : colors.muted,
					fontSize: 12,
					fontWeight: '700',
					textAlign: 'center',
				}}
			>
				{label}
			</Text>
		</Pressable>
	);
}

export function TextField({
	label,
	styles,
	...props
}: {
	label: string;
	styles: ReturnType<typeof formStyles> & { field: ViewStyle };
} & ComponentProps<typeof TextInput>) {
	return (
		<View style={styles.field}>
			<Text style={styles.fieldLabel}>{label}</Text>
			<TextInput
				placeholderTextColor={styles.placeholder.color}
				style={[styles.input, props.multiline && styles.multilineInput]}
				{...props}
			/>
		</View>
	);
}
