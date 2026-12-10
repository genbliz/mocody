import fs from "node:fs";
import path from "node:path";

const fileList = fs.globSync(["./dist/*.js", "./dist/*.cjs", "./dist/*.cts", "./dist/*.ts"]);

for (const fileUrl of fileList) {
  const source = path.resolve(fileUrl);
  const dest = `/Users/chris/projects/hospiman-projects/hospiman-backend/node_modules/mocody/dist/${path.basename(fileUrl)}`;

  await fs.promises.copyFile(source, dest);
  console.log({ source, dest });
}
