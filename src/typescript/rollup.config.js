import typescript from "@rollup/plugin-typescript";

export default {
  input: "src/index.ts",
  external: ["amqplib", "poly-bus"],
  output: [
    {
      file: "dist/index.mjs",
      format: "es",
      sourcemap: true,
    },
    {
      file: "dist/index.umd.js",
      format: "umd",
      name: "PolyBusRabbitMq",
      globals: {
        "poly-bus": "PolyBus",
        amqplib: "amqplib",
      },
      sourcemap: true,
    },
  ],
  plugins: [
    typescript({
      tsconfig: "./tsconfig.json",
      compilerOptions: {
        module: "ESNext",
      },
      declaration: false,
      emitDeclarationOnly: false,
    }),
  ],
};
