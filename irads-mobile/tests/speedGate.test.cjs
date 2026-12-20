const fs = require("node:fs");
const path = require("node:path");
const ts = require("typescript");
const vm = require("node:vm");
const assert = require("node:assert/strict");
const { test } = require("node:test");

const source = fs.readFileSync(
    path.join(__dirname, "../sensors/roadSensor.ts"),
    "utf8"
);

const compiled = ts.transpileModule(source, {
    compilerOptions: {
        module: ts.ModuleKind.CommonJS,
        target: ts.ScriptTarget.ES2022
    }
}).outputText;

const sensorModule = { exports: {} };

vm.runInNewContext(compiled, {
    module: sensorModule,
    exports: sensorModule.exports,
    require: (name) => {
        if (name === "expo-sensors") {
            return {
                Accelerometer: {},
                Gyroscope: {}
            };
        }

        throw new Error("Unexpected import: " + name);
    },
    console
});

const { checkSpeedGate } = sensorModule.exports;

const cases = [
    ["Stopped", 0, false],
    ["Walking slowly", 0.5, false],
    ["Just below threshold", 1.38, false],
    ["Above threshold", 1.5, true],
    ["Moving at 15 km/h", 15 / 3.6, true],
    ["GPS unavailable", null, false],
    ["Exact 5 km/h boundary", 5 / 3.6, true],
    ["Negative speed", -1, false],
    ["NaN speed", NaN, false],
    ["Infinite speed", Infinity, false],
    ["Undefined speed", undefined, false],
    ["Highway speed", 100 / 3.6, true]
];

for (const [label, speed, expected] of cases) {
    test(label, () => {
        const result = checkSpeedGate(speed);

        assert.equal(result.allowed, expected);
    });
}
