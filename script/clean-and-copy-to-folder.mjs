//@ts-check
import fs from "node:fs";
import path from "node:path";

/**
 *
 * @param {{src: string, dest: string}} param0
 */
export async function cleanAndCopyToFolder({ src, dest }) {
  // Ensure destination exists
  await fs.promises.mkdir(dest, { recursive: true });

  // Read all items in destination and delete each one
  const entries = await fs.promises.readdir(dest);
  await Promise.all(entries.map((entry) => fs.promises.rm(path.join(dest, entry), { recursive: true, force: true })));

  // Copy contents from source into destination
  await fs.promises.cp(src, dest, { recursive: true });
  console.log({ copied: true, from: src, to: dest });
}
