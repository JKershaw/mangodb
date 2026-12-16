/**
 * Conditional expression operators.
 */
import type { Document } from '../../types.ts';
import type { VariableContext, EvaluateExpressionFn } from '../types.ts';
import { getBSONTypeName } from '../helpers.ts';
import { MongoServerError } from '../../errors.ts';

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function evalCond(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown {
  let condition: unknown;
  let thenValue: unknown;
  let elseValue: unknown;

  if (isPlainObject(args)) {
    for (const key of Object.keys(args)) {
      if (key !== 'if' && key !== 'then' && key !== 'else') {
        throw new MongoServerError(`Unrecognized parameter to $cond: ${key}`, 17083);
      }
    }
    if (!('if' in args)) {
      throw new MongoServerError("Missing 'if' parameter to $cond", 17080);
    }
    if (!('then' in args)) {
      throw new MongoServerError("Missing 'then' parameter to $cond", 17081);
    }
    if (!('else' in args)) {
      throw new MongoServerError("Missing 'else' parameter to $cond", 17082);
    }
    condition = args.if;
    thenValue = args.then;
    elseValue = args.else;
  } else {
    const argCount = Array.isArray(args) ? args.length : 1;
    if (argCount !== 3) {
      throw new MongoServerError(
        `Expression $cond takes exactly 3 arguments. ${argCount} were passed in.`,
        16020
      );
    }
    [condition, thenValue, elseValue] = args as unknown[];
  }

  const evalCondition = evaluate(condition, doc, vars);

  if (evalCondition) {
    return evaluate(thenValue, doc, vars);
  } else {
    return evaluate(elseValue, doc, vars);
  }
}

export function evalIfNull(
  args: unknown[],
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown {
  const argCount = Array.isArray(args) ? args.length : 1;
  if (argCount < 2) {
    throw new MongoServerError(`$ifNull needs at least two arguments, had: ${argCount}`, 1257300);
  }

  for (const arg of args) {
    const value = evaluate(arg, doc, vars);
    if (value !== null && value !== undefined) {
      return value;
    }
  }
  return null;
}

/**
 * $switch - Evaluates a series of case expressions and returns the value of
 * the first expression that evaluates to true.
 */
export function evalSwitch(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown {
  if (!isPlainObject(args)) {
    throw new MongoServerError(
      `$switch requires an object as an argument, found: ${getBSONTypeName(args)}`,
      40060
    );
  }

  // Validate in field order, as the server's parser does.
  const branches: { case: unknown; then: unknown }[] = [];
  for (const [key, value] of Object.entries(args)) {
    if (key === 'branches') {
      if (!Array.isArray(value)) {
        throw new MongoServerError(
          `$switch expected an array for 'branches', found: ${getBSONTypeName(value)}`,
          40061
        );
      }
      for (const branch of value) {
        if (!isPlainObject(branch)) {
          throw new MongoServerError(
            `$switch expected each branch to be an object, found: ${getBSONTypeName(branch)}`,
            40062
          );
        }
        for (const branchKey of Object.keys(branch)) {
          if (branchKey !== 'case' && branchKey !== 'then') {
            throw new MongoServerError(
              `$switch found an unknown argument to a branch: ${branchKey}`,
              40063
            );
          }
        }
        if (!('case' in branch)) {
          throw new MongoServerError(
            "$switch requires each branch have a 'case' expression",
            40064
          );
        }
        if (!('then' in branch)) {
          throw new MongoServerError(
            "$switch requires each branch have a 'then' expression.",
            40065
          );
        }
        branches.push({ case: branch.case, then: branch.then });
      }
    } else if (key !== 'default') {
      throw new MongoServerError(`$switch found an unknown argument: ${key}`, 40067);
    }
  }

  if (branches.length === 0) {
    throw new MongoServerError('$switch requires at least one branch', 40068);
  }

  for (const branch of branches) {
    const caseResult = evaluate(branch.case, doc, vars);
    if (caseResult) {
      return evaluate(branch.then, doc, vars);
    }
  }

  if ('default' in args) {
    return evaluate(args.default, doc, vars);
  }

  throw new MongoServerError(
    '$switch could not find a matching branch for an input, and no default was specified.',
    40066
  );
}

/**
 * $let - Binds variables for use within a specified expression.
 *
 * Syntax: { $let: { vars: { <var1>: <expr1>, ... }, in: <expression> } }
 *
 * The vars field defines variables. The in expression uses these variables
 * with $$varName syntax. Variables defined in $let can shadow outer variables.
 */
export function evalLet(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown {
  if (!isPlainObject(args)) {
    throw new MongoServerError('$let only supports an object as its argument', 16874);
  }

  for (const key of Object.keys(args)) {
    if (key !== 'vars' && key !== 'in') {
      throw new MongoServerError(`Unrecognized parameter to $let: ${key}`, 16875);
    }
  }

  if (!('vars' in args)) {
    throw new MongoServerError("Missing 'vars' parameter to $let", 16876);
  }

  if (!('in' in args)) {
    throw new MongoServerError("Missing 'in' parameter to $let", 16877);
  }

  // The server accepts a BSON array here too (its indexes become the names).
  if (typeof args.vars !== 'object' || args.vars === null) {
    throw new MongoServerError('invalid parameter: expected an object (vars)', 10065);
  }

  const varEntries = Object.entries(args.vars as Record<string, unknown>);
  for (const [varName] of varEntries) {
    validateUserVariableName(varName);
  }

  // Evaluate each variable definition and merge with existing vars
  const newVars: VariableContext = { ...vars };
  for (const [varName, varExpr] of varEntries) {
    newVars[varName] = evaluate(varExpr, doc, vars);
  }

  // Evaluate the 'in' expression with the new variables
  return evaluate(args.in, doc, newVars);
}

/**
 * The server's rules for a user-defined variable name: it starts with a
 * lowercase ASCII letter or a non-ASCII character, and continues with ASCII
 * letters, digits, '_' or non-ASCII characters. CURRENT may be rebound.
 */
function validateUserVariableName(name: string): void {
  if (name === 'CURRENT') {
    return;
  }
  if (name.length === 0) {
    throw new MongoServerError('empty variable names are not allowed', 9);
  }
  const first = name.charCodeAt(0);
  if (!((first >= 0x61 && first <= 0x7a) || first > 0x7f)) {
    throw new MongoServerError(
      `'${name}' starts with an invalid character for a user variable name`,
      9
    );
  }
  for (const ch of name.slice(1)) {
    if (!/[A-Za-z0-9_]/.test(ch) && ch.charCodeAt(0) <= 0x7f) {
      throw new MongoServerError(
        `'${name}' contains an invalid character for a variable name: '${ch}'`,
        9
      );
    }
  }
}
