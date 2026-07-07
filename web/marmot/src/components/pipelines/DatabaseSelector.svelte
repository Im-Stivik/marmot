<script lang="ts">
	import IconifyIcon from '@iconify/svelte';

	interface Props {
		value?: string[];
		onchange?: (value: string[]) => void;
	}

	let { value = [], onchange }: Props = $props();

	let pendingInput = $state<HTMLInputElement | undefined>();

	function updateDatabases(next: string[]) {
		onchange?.(next);
	}

	export function commitPending(): void {
		const name = pendingInput?.value.trim();
		if (!name) return;
		updateDatabases([...(value || []), name]);
		pendingInput!.value = '';
	}
</script>

<div class="mt-6 border-t border-gray-200 dark:border-gray-700 pt-6">
	<span class="text-sm font-medium text-gray-700 dark:text-gray-300 mb-1 block">
		Target Databases
	</span>
	<p class="text-xs text-gray-500 dark:text-gray-400 mb-3">
		Limit discovery to specific databases. Leave empty to scan all non-template databases on the
		server.
	</p>
	{#if true}
		{@const databasesValue = value || []}
		<div class="space-y-2">
			{#each databasesValue as item, index (index)}
				<div class="flex items-center gap-2">
					<input
						type="text"
						value={item}
						oninput={(e) => {
							const target = e.target as HTMLInputElement;
							const next = [...databasesValue];
							next[index] = target.value;
							updateDatabases(next);
						}}
						placeholder="database_name"
						class="flex-1 px-4 py-2.5 border border-gray-300 dark:border-gray-600 rounded-lg bg-white dark:bg-gray-700 text-gray-900 dark:text-gray-100 focus:ring-2 focus:ring-earthy-terracotta-600 focus:border-transparent transition-all font-mono text-sm"
					/>
					<button
						type="button"
						onclick={(e) => {
							e.preventDefault();
							const next = [...databasesValue];
							next.splice(index, 1);
							updateDatabases(next);
						}}
						class="p-2 text-red-600 dark:text-red-400 hover:bg-red-50 dark:hover:bg-red-900/20 rounded-lg transition-colors"
						aria-label="Remove database"
					>
						<IconifyIcon icon="material-symbols:close" class="h-5 w-5" />
					</button>
				</div>
			{/each}
			<div class="flex items-center gap-2">
				<input
					type="text"
					placeholder="e.g. analytics"
					bind:this={pendingInput}
					onkeydown={(e) => {
						if (e.key === 'Enter') {
							e.preventDefault();
							commitPending();
						}
					}}
					class="flex-1 px-4 py-2.5 border-2 border-dashed border-gray-300 dark:border-gray-600 rounded-lg bg-white dark:bg-gray-700 text-gray-900 dark:text-gray-100 focus:ring-2 focus:ring-earthy-terracotta-600 focus:border-earthy-terracotta-600 transition-all font-mono text-sm"
				/>
			</div>
			<p class="text-xs text-gray-500 dark:text-gray-400">Press Enter to add a database</p>
		</div>
	{/if}
</div>
