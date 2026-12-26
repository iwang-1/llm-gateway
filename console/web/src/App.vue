<script setup lang="ts">
import { onMounted, onUnmounted, ref } from "vue";

type Event = { id: string; ts: string; model: string; served_model: string; provider: string; latency_ms: number; cache: string | null };
type Summary = { model: string; requests: number; latency_ms: number; tokens: number };

const q = ref(""), events = ref<Event[]>([]), summary = ref<Summary[]>([]), error = ref("");

async function get<T>(url: string): Promise<T> {
  const r = await fetch(url);
  if (!r.ok) throw new Error(`${url}: HTTP ${r.status}`);
  return r.json();
}

async function load() {
  try {
    const url = q.value.trim() ? `/api/search?q=${encodeURIComponent(q.value.trim())}` : "/api/events";
    [events.value, summary.value] = await Promise.all([get<Event[]>(url), get<Summary[]>("/api/summary")]);
    error.value = "";
  } catch (e) {
    error.value = (e as Error).message;
  }
}

let timer = 0;
onMounted(() => { load(); timer = window.setInterval(load, 5000); });
onUnmounted(() => window.clearInterval(timer));
</script>

<template>
  <main>
    <h1>Gateway console</h1>
    <p v-if="error" role="alert">{{ error }}</p>
    <table>
      <thead><tr><th>Model</th><th>Requests</th><th>Mean latency</th><th>Tokens</th></tr></thead>
      <tbody><tr v-for="s in summary" :key="s.model"><td>{{ s.model }}</td><td>{{ s.requests }}</td><td>{{ Math.round(s.latency_ms) }} ms</td><td>{{ s.tokens }}</td></tr></tbody>
    </table>
    <form @submit.prevent="load">
      <label>Search model, provider or cache result <input v-model="q" type="search"></label>
      <button>Search</button>
    </form>
    <p v-if="!events.length && !error">No requests recorded yet.</p>
    <table v-else>
      <thead><tr><th>Time</th><th>Asked for</th><th>Served by</th><th>Provider</th><th>Latency</th><th>Cache</th></tr></thead>
      <tbody><tr v-for="e in events" :key="e.id"><td>{{ new Date(e.ts).toLocaleTimeString() }}</td><td>{{ e.model }}</td><td>{{ e.served_model }}</td><td>{{ e.provider }}</td><td>{{ e.latency_ms }} ms</td><td>{{ e.cache ?? "off" }}</td></tr></tbody>
    </table>
  </main>
</template>

<style>
body { font: 15px/1.5 system-ui, sans-serif; margin: 2rem auto; max-width: 60rem; padding: 0 1rem; }
table { width: 100%; border-collapse: collapse; margin: 1rem 0; }
th, td { text-align: left; padding: .35rem .5rem; border-bottom: 1px solid #8884; }
</style>
