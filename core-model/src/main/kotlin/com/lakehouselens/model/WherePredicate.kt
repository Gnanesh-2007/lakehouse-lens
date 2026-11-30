package com.lakehouselens.model

import java.math.BigDecimal

/** Shared AST for offline Data-Skipping / Predicate Pruning simulation across Iceberg & Delta. */
sealed interface WhereExpr {
    data class And(val left: WhereExpr, val right: WhereExpr) : WhereExpr
    data class Or(val left: WhereExpr, val right: WhereExpr) : WhereExpr
    data class Not(val inner: WhereExpr) : WhereExpr
    data class Comparison(
        val column: String,
        val op: ComparisonOp,
        val literal: SqlLiteral,
    ) : WhereExpr

    data class InList(
        val column: String,
        val values: List<SqlLiteral>,
        val negated: Boolean = false,
    ) : WhereExpr

    data class IsNull(
        val column: String,
        val negated: Boolean = false,
    ) : WhereExpr
}

enum class ComparisonOp {
    EQ,
    NEQ,
    LT,
    LTE,
    GT,
    GTE,
}

sealed interface SqlLiteral {
    data class Str(val value: String) : SqlLiteral
    data class IntVal(val value: Long) : SqlLiteral
    data class DecVal(val value: BigDecimal) : SqlLiteral
    data class BoolVal(val value: Boolean) : SqlLiteral
}

/**
 * Pure Kotlin recursive-descent SQL `WHERE` parser supporting `AND`, `OR`, `NOT`, parentheses,
 * `=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`, `IN (...)`, `NOT IN (...)`, `IS NULL`, `IS NOT NULL`.
 */
object WherePredicateParser {

    fun parse(rawSql: String): WhereExpr {
        val stripped = rawSql.trim().let {
            if (it.startsWith("WHERE ", ignoreCase = true)) it.substring(6).trim() else it
        }
        require(stripped.isNotEmpty()) { "WHERE predicate must not be empty" }
        val tokens = tokenize(stripped)
        val parser = Parser(tokens)
        val expr = parser.parseOr()
        if (!parser.isAtEnd()) {
            throw IllegalArgumentException("Unexpected token near '${parser.peek().raw}' in predicate: $rawSql")
        }
        return expr
    }

    /** Extracts referenced column names for clustering / sort-order insights. */
    fun extractColumns(expr: WhereExpr): Set<String> {
        val cols = linkedSetOf<String>()
        fun visit(node: WhereExpr) {
            when (node) {
                is WhereExpr.And -> {
                    visit(node.left)
                    visit(node.right)
                }
                is WhereExpr.Or -> {
                    visit(node.left)
                    visit(node.right)
                }
                is WhereExpr.Not -> visit(node.inner)
                is WhereExpr.Comparison -> cols += node.column
                is WhereExpr.InList -> cols += node.column
                is WhereExpr.IsNull -> cols += node.column
            }
        }
        visit(expr)
        return cols
    }

    private enum class TokenKind {
        IDENT,
        STRING,
        NUMBER,
        LPAREN,
        RPAREN,
        COMMA,
        OP,
        EOF,
    }

    private data class Token(val kind: TokenKind, val raw: String)

    private fun tokenize(input: String): List<Token> {
        val tokens = ArrayList<Token>()
        var i = 0
        val n = input.length
        while (i < n) {
            val ch = input[i]
            when {
                ch.isWhitespace() -> i++
                ch == '(' -> {
                    tokens += Token(TokenKind.LPAREN, "(")
                    i++
                }
                ch == ')' -> {
                    tokens += Token(TokenKind.RPAREN, ")")
                    i++
                }
                ch == ',' -> {
                    tokens += Token(TokenKind.COMMA, ",")
                    i++
                }
                ch == '\'' || ch == '"' -> {
                    val quote = ch
                    i++
                    val sb = StringBuilder()
                    var closed = false
                    while (i < n) {
                        val c = input[i]
                        if (c == quote) {
                            if (i + 1 < n && input[i + 1] == quote) {
                                sb.append(quote)
                                i += 2
                            } else {
                                i++
                                closed = true
                                break
                            }
                        } else {
                            sb.append(c)
                            i++
                        }
                    }
                    require(closed) { "Unterminated string literal in WHERE clause" }
                    tokens += Token(if (quote == '"') TokenKind.IDENT else TokenKind.STRING, sb.toString())
                }
                ch == '`' -> {
                    i++
                    val sb = StringBuilder()
                    var closed = false
                    while (i < n) {
                        val c = input[i]
                        if (c == '`') {
                            i++
                            closed = true
                            break
                        }
                        sb.append(c)
                        i++
                    }
                    require(closed) { "Unterminated quoted identifier in WHERE clause" }
                    tokens += Token(TokenKind.IDENT, sb.toString())
                }
                ch in charArrayOf('=', '<', '>', '!') -> {
                    val two = if (i + 1 < n) input.substring(i, i + 2) else ""
                    if (two in setOf("<=", ">=", "!=", "<>")) {
                        tokens += Token(TokenKind.OP, two)
                        i += 2
                    } else if (ch in charArrayOf('=', '<', '>')) {
                        tokens += Token(TokenKind.OP, ch.toString())
                        i++
                    } else {
                        throw IllegalArgumentException("Unexpected operator '$ch' at index $i")
                    }
                }
                ch == '-' || ch.isDigit() -> {
                    val start = i
                    if (ch == '-') i++
                    var seenDot = false
                    while (i < n) {
                        val c = input[i]
                        if (c.isDigit()) {
                            i++
                        } else if (c == '.' && !seenDot) {
                            seenDot = true
                            i++
                        } else {
                            break
                        }
                    }
                    val num = input.substring(start, i)
                    require(num != "-") { "Invalid '-' at index $start" }
                    tokens += Token(TokenKind.NUMBER, num)
                }
                ch.isLetter() || ch == '_' -> {
                    val start = i
                    while (i < n && (input[i].isLetterOrDigit() || input[i] == '_' || input[i] == '.')) {
                        i++
                    }
                    tokens += Token(TokenKind.IDENT, input.substring(start, i))
                }
                else -> throw IllegalArgumentException("Unexpected character '$ch' at index $i in predicate: $input")
            }
        }
        tokens += Token(TokenKind.EOF, "")
        return tokens
    }

    private class Parser(private val tokens: List<Token>) {
        private var pos = 0

        fun isAtEnd(): Boolean = peek().kind == TokenKind.EOF

        fun peek(): Token = tokens[pos]

        private fun advance(): Token = tokens[pos++]

        private fun matchKeyword(kw: String): Boolean {
            val t = peek()
            if (t.kind == TokenKind.IDENT && t.raw.equals(kw, ignoreCase = true)) {
                pos++
                return true
            }
            return false
        }

        private fun expectKind(kind: TokenKind, desc: String): Token {
            val t = peek()
            require(t.kind == kind) { "Expected $desc, found '${t.raw}'" }
            return advance()
        }

        fun parseOr(): WhereExpr {
            var left = parseAnd()
            while (matchKeyword("OR")) {
                val right = parseAnd()
                left = WhereExpr.Or(left, right)
            }
            return left
        }

        private fun parseAnd(): WhereExpr {
            var left = parseUnary()
            while (matchKeyword("AND")) {
                val right = parseUnary()
                left = WhereExpr.And(left, right)
            }
            return left
        }

        private fun parseUnary(): WhereExpr {
            if (matchKeyword("NOT")) {
                return WhereExpr.Not(parseUnary())
            }
            if (peek().kind == TokenKind.LPAREN) {
                advance()
                val inner = parseOr()
                expectKind(TokenKind.RPAREN, "')'")
                return inner
            }
            return parsePredicate()
        }

        private fun parsePredicate(): WhereExpr {
            val col = expectKind(TokenKind.IDENT, "column identifier").raw
            if (matchKeyword("IS")) {
                val negated = matchKeyword("NOT")
                require(matchKeyword("NULL")) { "Expected NULL after IS" }
                return WhereExpr.IsNull(col, negated = negated)
            }
            val notIn = if (matchKeyword("NOT")) {
                require(matchKeyword("IN")) { "Expected IN after NOT" }
                true
            } else {
                false
            }
            if (notIn || matchKeyword("IN")) {
                expectKind(TokenKind.LPAREN, "'('")
                val vals = ArrayList<SqlLiteral>()
                do {
                    vals += parseLiteral()
                } while (peek().kind == TokenKind.COMMA && run { advance(); true })
                expectKind(TokenKind.RPAREN, "')'")
                require(vals.isNotEmpty()) { "IN list must not be empty" }
                return WhereExpr.InList(col, vals, negated = notIn)
            }
            val opToken = expectKind(TokenKind.OP, "comparison operator").raw
            val op = when (opToken) {
                "=" -> ComparisonOp.EQ
                "!=", "<>" -> ComparisonOp.NEQ
                "<" -> ComparisonOp.LT
                "<=" -> ComparisonOp.LTE
                ">" -> ComparisonOp.GT
                ">=" -> ComparisonOp.GTE
                else -> throw IllegalArgumentException("Unsupported operator: $opToken")
            }
            val literal = parseLiteral()
            return WhereExpr.Comparison(col, op, literal)
        }

        private fun parseLiteral(): SqlLiteral {
            val t = advance()
            return when (t.kind) {
                TokenKind.STRING -> SqlLiteral.Str(t.raw)
                TokenKind.NUMBER -> {
                    if (t.raw.contains('.')) {
                        SqlLiteral.DecVal(BigDecimal(t.raw))
                    } else {
                        t.raw.toLongOrNull()?.let { SqlLiteral.IntVal(it) }
                            ?: SqlLiteral.DecVal(BigDecimal(t.raw))
                    }
                }
                TokenKind.IDENT -> when {
                    t.raw.equals("true", ignoreCase = true) -> SqlLiteral.BoolVal(true)
                    t.raw.equals("false", ignoreCase = true) -> SqlLiteral.BoolVal(false)
                    else -> throw IllegalArgumentException("Expected literal value, found '${t.raw}'")
                }
                else -> throw IllegalArgumentException("Expected literal value, found '${t.raw}'")
            }
        }
    }
}
