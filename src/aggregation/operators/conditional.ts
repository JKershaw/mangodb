/**
 * Conditional expression operators: `$cond`, `$ifNull`, `$switch` and `$let`. Each has a
 * parse function (the contract is at the top of `operators/index.ts`) that holds every
 * argument check and names the operands; the handler parses, then evaluates.
 */
import type { Document } from '../../types.ts';
import type { VariableContext, EvaluateExpressionFn } from '../types.ts';
import { getBSONTypeName } from '../helpers.ts';
import { MongoServerError } from '../../errors.ts';
import { expressionParseError } from '../stage-errors.ts';
import { operand, bound, checkVariableName, type Operand } from '../operand.ts';

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export interface CondParsed {
  if: Operand;
  then: Operand;
  else: Operand;
}

/** `{$cond: [if, then, else]}` or `{$cond: {if, then, else}}`; operands in the order written. */
export function parseCond(args: unknown): CondParsed {
  if (isPlainObject(args)) {
    // The operands are set in key order, which is the order the server parses them in.
    const parsed: Partial<CondParsed> = {};
    for (const [key, value] of Object.entries(args)) {
      if (key !== 'if' && key !== 'then' && key !== 'else') {
        throw expressionParseError(`Unrecognized parameter to $cond: ${key}`, 17083);
      }
      parsed[key] = operand(value);
    }
    if (!parsed.if) throw expressionParseError("Missing 'if' parameter to $cond", 17080);
    if (!parsed.then) throw expressionParseError("Missing 'then' parameter to $cond", 17081);
    if (!parsed.else) throw expressionParseError("Missing 'else' parameter to $cond", 17082);
    return parsed as CondParsed;
  }
  const argCount = Array.isArray(args) ? args.length : 1;
  if (!Array.isArray(args) || argCount !== 3) {
    throw expressionParseError(
      `Expression $cond takes exactly 3 arguments. ${argCount} were passed in.`,
      16020
    );
  }
  return { if: operand(args[0]), then: operand(args[1]), else: operand(args[2]) };
}

export function evalCond(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown {
  const parsed = parseCond(args);
  const branch = evaluate(parsed.if.expr, doc, vars) ? parsed.then : parsed.else;
  return evaluate(branch.expr, doc, vars);
}

export interface IfNullParsed {
  values: Operand[];
}

/** `{$ifNull: [a, b, ...]}`: at least two arguments; the last is the default. */
export function parseIfNull(args: unknown): IfNullParsed {
  const argCount = Array.isArray(args) ? args.length : 1;
  if (!Array.isArray(args) || argCount < 2) {
    throw expressionParseError(`$ifNull needs at least two arguments, had: ${argCount}`, 1257300);
  }
  return { values: args.map((arg) => operand(arg)) };
}

export function evalIfNull(
  args: unknown[],
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown {
  for (const arg of parseIfNull(args).values) {
    const value = evaluate(arg.expr, doc, vars);
    if (value !== null && value !== undefined) {
      return value;
    }
  }
  return null;
}

export interface SwitchParsed {
  branches: { case: Operand; then: Operand }[];
  default?: Operand;
}

/** `{$switch: {branches: [{case, then}, ...], default}}`; operands in the order written. */
export function parseSwitch(args: unknown): SwitchParsed {
  if (!isPlainObject(args)) {
    throw expressionParseError(
      `$switch requires an object as an argument, found: ${getBSONTypeName(args)}`,
      40060
    );
  }

  // Validate in field order, as the server's parser does.
  const parsed: Partial<SwitchParsed> = {};
  for (const [key, value] of Object.entries(args)) {
    if (key === 'branches') {
      if (!Array.isArray(value)) {
        throw expressionParseError(
          `$switch expected an array for 'branches', found: ${getBSONTypeName(value)}`,
          40061
        );
      }
      const branches: SwitchParsed['branches'] = [];
      for (const branch of value) {
        if (!isPlainObject(branch)) {
          throw expressionParseError(
            `$switch expected each branch to be an object, found: ${getBSONTypeName(branch)}`,
            40062
          );
        }
        for (const branchKey of Object.keys(branch)) {
          if (branchKey !== 'case' && branchKey !== 'then') {
            throw expressionParseError(
              `$switch found an unknown argument to a branch: ${branchKey}`,
              40063
            );
          }
        }
        if (!('case' in branch)) {
          throw expressionParseError(
            "$switch requires each branch have a 'case' expression",
            40064
          );
        }
        if (!('then' in branch)) {
          throw expressionParseError(
            "$switch requires each branch have a 'then' expression.",
            40065
          );
        }
        branches.push({ case: operand(branch.case), then: operand(branch.then) });
      }
      parsed.branches = branches;
    } else if (key === 'default') {
      parsed.default = operand(value);
    } else {
      throw expressionParseError(`$switch found an unknown argument: ${key}`, 40067);
    }
  }

  if (parsed.branches === undefined || parsed.branches.length === 0) {
    throw expressionParseError('$switch requires at least one branch', 40068);
  }
  return parsed as SwitchParsed;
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
  const parsed = parseSwitch(args);

  for (const branch of parsed.branches) {
    if (evaluate(branch.case.expr, doc, vars)) {
      return evaluate(branch.then.expr, doc, vars);
    }
  }

  if (parsed.default) {
    return evaluate(parsed.default.expr, doc, vars);
  }

  // Not a parse error: the server raises it when no branch matches a document.
  throw new MongoServerError(
    '$switch could not find a matching branch for an input, and no default was specified.',
    40066
  );
}

export interface LetParsed {
  /** The variables' expressions, in the order written, evaluated in the enclosing scope. */
  vars: Operand[];
  /** The body: it binds the variables' names, in the same order. */
  in: Operand;
}

/**
 * `{$let: {vars: {name: expr, ...}, in: expr}}`. The variables' expressions do not see one
 * another; only `in` sees the names.
 */
export function parseLet(args: unknown): LetParsed {
  if (!isPlainObject(args)) {
    throw expressionParseError('$let only supports an object as its argument', 16874);
  }

  for (const key of Object.keys(args)) {
    if (key !== 'vars' && key !== 'in') {
      throw expressionParseError(`Unrecognized parameter to $let: ${key}`, 16875);
    }
  }

  if (!('vars' in args)) {
    throw expressionParseError("Missing 'vars' parameter to $let", 16876);
  }

  if (!('in' in args)) {
    throw expressionParseError("Missing 'in' parameter to $let", 16877);
  }

  // The server accepts a BSON array here too (its indexes become the names).
  if (typeof args.vars !== 'object' || args.vars === null) {
    throw expressionParseError('invalid parameter: expected an object (vars)', 10065);
  }

  const entries = Object.entries(args.vars as Record<string, unknown>);
  for (const [name] of entries) {
    checkVariableName(name, 'write');
  }
  return {
    vars: entries.map(([, expr]) => operand(expr)),
    in: operand(
      args.in,
      entries.map(([name]) => name)
    ),
  };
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
  const parsed = parseLet(args);
  const values = parsed.vars.map((v) => evaluate(v.expr, doc, vars));
  return evaluate(parsed.in.expr, doc, bound(vars, parsed.in, values));
}
