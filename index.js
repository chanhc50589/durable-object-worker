import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";

export class Store extends DurableObject {
  async create(value) {
    return this.ctx.storage.transaction(async (tx) => {
      if ((await tx.get("value")) !== undefined) return false;
      await tx.put("value", value);
      return true;
    });
  }

  async read() {
    const value = await this.ctx.storage.get("value");
    return value === undefined
      ? { found: false }
      : { found: true, value };
  }

  async update(value) {
    return this.ctx.storage.transaction(async (tx) => {
      if ((await tx.get("value")) === undefined) return false;
      await tx.put("value", value);
      return true;
    });
  }

  async delete() {
    return this.ctx.storage.delete("value");
  }
}

export class StoreService extends WorkerEntrypoint {
  #object(key) {
    const id = this.env.STORE.idFromName(key);
    return this.env.STORE.get(id);
  }

  async create(key, value) {
    return this.#object(key).create(value);
  }

  async read(key) {
    return this.#object(key).read();
  }

  async update(key, value) {
    return this.#object(key).update(value);
  }

  async delete(key) {
    return this.#object(key).delete();
  }

  // HTTP isn't used for this service binding.
  async fetch() {
    return new Response(null, { status: 404 });
  }
}

// Wrangler expects a default entrypoint; this one doesn't serve an HTTP API.
export default class extends WorkerEntrypoint {
  async fetch() {
    return new Response(null, { status: 404 });
  }
}
