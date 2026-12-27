import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  SparkError, isSparkError,
} from 'spark-typescript/errors';
import { isSparkError as fromRoot } from 'spark-typescript';

test('isSparkError matches the public class and code', () => {
  assert.equal(fromRoot, isSparkError);
  const error = new SparkError('TASK_FAILED', 'Stage failed');
  assert.ok(isSparkError(error));
  assert.ok(isSparkError(error, 'TASK_FAILED'));
  assert.ok(isSparkError(error, 'different', 'TASK_FAILED'));
  assert.equal(isSparkError(error, 'different'), false);
  assert.equal(isSparkError({ code: 'TASK_FAILED' }), false);
  assert.equal(isSparkError(null), false);
});
