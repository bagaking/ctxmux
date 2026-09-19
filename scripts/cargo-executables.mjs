export function cargoExecutables(output) {
  const executables = new Map();
  for (const line of output.trimEnd().split("\n")) {
    const artifact = JSON.parse(line);
    if (artifact.reason === "compiler-artifact" && artifact.executable) {
      executables.set(artifact.target.name, artifact.executable);
    }
  }
  return executables;
}
