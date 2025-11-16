#!/usr/bin/env node
// Simple test runner script
import { spawn } from 'child_process';

const args = process.argv.slice(2);
const jestArgs = ['--experimental-vm-modules', 'node_modules/jest/bin/jest.js', ...args];

const jest = spawn('node', jestArgs, {
  stdio: 'inherit',
  shell: true
});

jest.on('close', (code) => {
  process.exit(code || 0);
});

