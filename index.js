import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";

function removeDuplicatesByProperty(arr, property = null) {
  const seen = new Set();

  return arr.filter((item) => {
    const value = property === null ? item : item?.[property];

    if (seen.has(value)) return false;
    seen.add(value);
    return true;
  });
}

export class Store extends DurableObject {
  #isKey(key) {
    return typeof key === "string" && key.trim().length > 0 && key !== "data";
  }

  async read(key) {
    const records = await this.ctx.storage.get("records") ?? new Map();

    // Reserved aggregate read; "data" cannot be used as a stored key.
    if (key === "data") {
      return {
        success: true,
        data: Object.fromEntries(records),
      };
    }

    if (!this.#isKey(key) || !records.has(key)) {
      return { success: false };
    }

    return {
      success: true,
      data: { [key]: records.get(key) },
    };
  }

  async update(key, value) {
    if (!this.#isKey(key)) return { success: false };

    return this.ctx.storage.transaction(async (tx) => {
      const records = await tx.get("records") ?? new Map();
      const record = records.get(key) ?? { value: [] };

      // update() appends, so the current value must be an array.
      if (!Array.isArray(record.value)) return { success: false };

      // Keep the newest items: remove the oldest item(s) before appending.
      if (record.set?.type === "queue") {
        while (record.value.length >= record.set.qty) {
          record.value.shift();
        }
      }

      record.value.push(value);
      records.set(key, record);
      await tx.put("records", records);

      return { success: true };
    });
  }

async getValue(key) {
  if (!this.#isKey(key)) return { success: false };

  const records = await this.ctx.storage.get("records") ?? new Map();
  const record = records.get(key);

  if (!record) return { success: false };

  return { success: true, value: record.value };
}

  async set(key, config) {
    if (
      !this.#isKey(key) ||
      config?.type !== "queue" ||
      !Number.isInteger(config.qty) ||
      config.qty < 1
    ) {
      return { success: false };
    }

    return this.ctx.storage.transaction(async (tx) => {
      const records = await tx.get("records") ?? new Map();
      const record = records.get(key) ?? { value: [] };

      if (!Array.isArray(record.value)) return { success: false };

      record.set = { type: "queue", qty: config.qty };
      record.value = record.value.slice(-config.qty); // head (0, config.qty);

      records.set(key, record);
      await tx.put("records", records);

      return { success: true };
    });
  }

  async dedupe(key, property = null) {
    if (!this.#isKey(key)) return { success: false };

    return this.ctx.storage.transaction(async (tx) => {
      const records = await tx.get("records") ?? new Map();
      const record = records.get(key);

      if (!record || !Array.isArray(record.value)) {
        return { success: false };
      }

      record.value = removeDuplicatesByProperty(record.value, property);
      records.set(key, record);
      await tx.put("records", records);

      return { success: true };
    });
  }

  async shift(key) {
    return this.#removeArrayElement(key, "shift");
  }

  async pop(key) {
    return this.#removeArrayElement(key, "pop");
  }

  async #removeArrayElement(key, method) {
    if (!this.#isKey(key)) return { success: false };

    return this.ctx.storage.transaction(async (tx) => {
      const records = await tx.get("records") ?? new Map();
      const record = records.get(key);

      if (!record || !Array.isArray(record.value) || record.value.length === 0) {
        return { success: false };
      }

      record.value[method]();
      records.set(key, record);
      await tx.put("records", records);

      return { success: true };
    });
  }

  async replace(key, value) {
    if (!this.#isKey(key)) return { success: false };

    return this.ctx.storage.transaction(async (tx) => {
      const records = await tx.get("records") ?? new Map();
      const record = records.get(key) ?? {};

      if (record.set?.type === "queue") {
        const values = Array.isArray(value) ? value : [value];
        record.value = values.slice(-record.set.qty); // head (0, record.set.qty);
      } else {
        record.value = value;
      }

      records.set(key, record);
      await tx.put("records", records);

      return { success: true };
    });
  }

  async delete(key) {
    if (!this.#isKey(key)) return { success: false };

    return this.ctx.storage.transaction(async (tx) => {
      const records = await tx.get("records") ?? new Map();

      if (!records.has(key)) return { success: false };

      records.delete(key);
      await tx.put("records", records);

      return { success: true };
    });
  }
}

export class StoreService extends WorkerEntrypoint {
  #object() {
    const id = this.env.STORE.idFromName("store");
    return this.env.STORE.get(id);
  }

  read(key) {
    return this.#object().read(key);
  }

  update(key, value) {
    return this.#object().update(key, value);
  }

getValue(key) {
  return this.#object().getValue(key);
}

  set(key, config) {
    return this.#object().set(key, config);
  }

  dedupe(key, property = null) {
    return this.#object().dedupe(key, property);
  }

  shift(key) {
    return this.#object().shift(key);
  }

  pop(key) {
    return this.#object().pop(key);
  }

  replace(key, value) {
    return this.#object().replace(key, value);
  }

  delete(key) {
    return this.#object().delete(key);
  }

  async fetch() {
    return new Response(null, { status: 404 });
  }
}

export default class extends WorkerEntrypoint {
  async fetch() {
    return new Response(null, { status: 404 });
  }
}
