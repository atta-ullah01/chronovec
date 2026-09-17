#include "exec/planner/sql_adapter.hpp"

#include <cctype>
#include <stdexcept>
#include <string>
#include <vector>

namespace chronovec {

namespace {

enum class TokKind {
    EOF_TOK,
    IDENT,
    INT_LIT,
    FLOAT_LIT,
    STR_LIT,
    COMMA,
    DOT,
    LPAREN,
    RPAREN,
    STAR,
    PLUS,
    MINUS,
    SLASH,
    EQ,
    NE,
    LT,
    LE,
    GT,
    GE,
    SEMI,
};

struct Token {
    TokKind kind = TokKind::EOF_TOK;
    std::string text;
    std::string upper;
};

std::string to_upper(std::string_view s) {
    std::string out(s);
    for (char& c : out) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
    return out;
}

// Parses "YYYY-MM-DD[ HH:MM:SS[.fffffffff]]" or ISO8601 "T"/"Z" into Unix epoch nanoseconds.
int64_t parse_timestamp_ns(std::string_view s) {
    // Expect at least YYYY-MM-DD
    if (s.size() < 10 || s[4] != '-' || s[7] != '-') {
        throw std::invalid_argument("Invalid TIMESTAMP literal: " + std::string(s));
    }
    int64_t year = std::stoll(std::string(s.substr(0, 4)));
    int month = std::stoi(std::string(s.substr(5, 2)));
    int day = std::stoi(std::string(s.substr(8, 2)));

    // Civil date -> days since Unix epoch
    year -= month <= 2;
    int64_t era = (year >= 0 ? year : year - 399) / 400;
    uint32_t yoe = static_cast<uint32_t>(year - era * 400);
    uint32_t doy = (153 * (month + (month > 2 ? -3 : 9)) + 2) / 5 + day - 1;
    uint32_t doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    int64_t days = era * 146097 + static_cast<int64_t>(doe) - 719468;

    int64_t hh = 0, mm = 0, ss = 0, ns = 0;
    if (s.size() > 10) {
        size_t pos = 10;
        if (s[pos] == ' ' || s[pos] == 'T' || s[pos] == 't') ++pos;
        if (pos + 8 <= s.size()) {
            hh = std::stoll(std::string(s.substr(pos, 2)));
            mm = std::stoll(std::string(s.substr(pos + 3, 2)));
            ss = std::stoll(std::string(s.substr(pos + 6, 2)));
            pos += 8;
            if (pos < s.size() && s[pos] == '.') {
                ++pos;
                size_t end = pos;
                while (end < s.size() && std::isdigit(static_cast<unsigned char>(s[end]))) ++end;
                std::string frac(s.substr(pos, end - pos));
                if (frac.size() > 9) frac.resize(9);
                while (frac.size() < 9) frac.push_back('0');
                ns = std::stoll(frac);
            }
        }
    }
    int64_t total_sec = days * 86400LL + hh * 3600LL + mm * 60LL + ss;
    return total_sec * 1'000'000'000LL + ns;
}

std::vector<Token> tokenize(std::string_view sql) {
    std::vector<Token> toks;
    size_t i = 0;
    while (i < sql.size()) {
        char c = sql[i];
        if (std::isspace(static_cast<unsigned char>(c))) {
            ++i;
            continue;
        }
        if (c == '-' && i + 1 < sql.size() && sql[i + 1] == '-') {
            while (i < sql.size() && sql[i] != '\n') ++i;
            continue;
        }
        if (c == '\'') {
            ++i;
            std::string val;
            while (i < sql.size()) {
                if (sql[i] == '\'' && i + 1 < sql.size() && sql[i + 1] == '\'') {
                    val.push_back('\'');
                    i += 2;
                } else if (sql[i] == '\'') {
                    ++i;
                    break;
                } else {
                    val.push_back(sql[i++]);
                }
            }
            toks.push_back(Token{TokKind::STR_LIT, val, val});
            continue;
        }
        if (std::isdigit(static_cast<unsigned char>(c))) {
            size_t start = i;
            bool is_float = false;
            while (i < sql.size() && std::isdigit(static_cast<unsigned char>(sql[i]))) ++i;
            if (i < sql.size() && sql[i] == '.') {
                is_float = true;
                ++i;
                while (i < sql.size() && std::isdigit(static_cast<unsigned char>(sql[i]))) ++i;
            }
            if (i < sql.size() && (sql[i] == 'e' || sql[i] == 'E')) {
                is_float = true;
                ++i;
                if (i < sql.size() && (sql[i] == '+' || sql[i] == '-')) ++i;
                while (i < sql.size() && std::isdigit(static_cast<unsigned char>(sql[i]))) ++i;
            }
            std::string num(sql.substr(start, i - start));
            toks.push_back(Token{is_float ? TokKind::FLOAT_LIT : TokKind::INT_LIT, num, num});
            continue;
        }
        if (std::isalpha(static_cast<unsigned char>(c)) || c == '_') {
            size_t start = i;
            while (i < sql.size() &&
                   (std::isalnum(static_cast<unsigned char>(sql[i])) || sql[i] == '_')) {
                ++i;
            }
            std::string id(sql.substr(start, i - start));
            toks.push_back(Token{TokKind::IDENT, id, to_upper(id)});
            continue;
        }
        if (c == '<' && i + 1 < sql.size() && sql[i + 1] == '=') {
            toks.push_back(Token{TokKind::LE, "<=", "<="});
            i += 2;
            continue;
        }
        if (c == '<' && i + 1 < sql.size() && sql[i + 1] == '>') {
            toks.push_back(Token{TokKind::NE, "<>", "<>"});
            i += 2;
            continue;
        }
        if (c == '>' && i + 1 < sql.size() && sql[i + 1] == '=') {
            toks.push_back(Token{TokKind::GE, ">=", ">="});
            i += 2;
            continue;
        }
        if (c == '!' && i + 1 < sql.size() && sql[i + 1] == '=') {
            toks.push_back(Token{TokKind::NE, "!=", "!="});
            i += 2;
            continue;
        }
        TokKind k = TokKind::EOF_TOK;
        switch (c) {
            case ',': k = TokKind::COMMA; break;
            case '.': k = TokKind::DOT; break;
            case '(': k = TokKind::LPAREN; break;
            case ')': k = TokKind::RPAREN; break;
            case '*': k = TokKind::STAR; break;
            case '+': k = TokKind::PLUS; break;
            case '-': k = TokKind::MINUS; break;
            case '/': k = TokKind::SLASH; break;
            case '=': k = TokKind::EQ; break;
            case '<': k = TokKind::LT; break;
            case '>': k = TokKind::GT; break;
            case ';': k = TokKind::SEMI; break;
            default:
                throw std::runtime_error(std::string("Unexpected character in SQL: ") + c);
        }
        toks.push_back(Token{k, std::string(1, c), std::string(1, c)});
        ++i;
    }
    toks.push_back(Token{TokKind::EOF_TOK, "", ""});
    return toks;
}

class Parser {
public:
    explicit Parser(std::vector<Token> toks) : toks_(std::move(toks)) {}

    SelectQuery parse_query() {
        SelectQuery q;
        expect_kw("SELECT");
        q.select_list = parse_select_list();

        expect_kw("FROM");
        q.from_table = expect_ident();
        q.from_alias = parse_optional_alias();

        if (is_join_start()) {
            q.join = parse_join();
        }
        if (match_kw("WHERE")) {
            q.where_expr = parse_or();
        }
        if (match_kw("GROUP")) {
            expect_kw("BY");
            do {
                q.group_by.push_back(parse_arith());
            } while (match(TokKind::COMMA));
        }
        if (match_kw("HAVING")) {
            q.having_expr = parse_or();
        }
        if (match_kw("ORDER")) {
            expect_kw("BY");
            do {
                OrderByItem item;
                item.expr = parse_arith();
                if (match_kw("DESC")) {
                    item.desc = true;
                } else {
                    match_kw("ASC");
                    item.desc = false;
                }
                q.order_by.push_back(std::move(item));
            } while (match(TokKind::COMMA));
        }
        if (match_kw("LIMIT")) {
            if (peek().kind != TokKind::INT_LIT) {
                throw std::runtime_error("Expected integer after LIMIT");
            }
            q.limit = std::stoll(consume().text);
        }
        match(TokKind::SEMI);
        if (peek().kind != TokKind::EOF_TOK) {
            throw std::runtime_error("Unexpected trailing token in SQL: " + peek().text);
        }
        return q;
    }

private:
    std::vector<Token> toks_;
    size_t pos_ = 0;

    const Token& peek(size_t offset = 0) const {
        size_t idx = std::min(pos_ + offset, toks_.size() - 1);
        return toks_[idx];
    }
    const Token& consume() { return toks_[pos_++]; }
    bool match(TokKind k) {
        if (peek().kind == k) {
            ++pos_;
            return true;
        }
        return false;
    }
    bool check_kw(const char* kw) const {
        return peek().kind == TokKind::IDENT && peek().upper == kw;
    }
    bool match_kw(const char* kw) {
        if (check_kw(kw)) {
            ++pos_;
            return true;
        }
        return false;
    }
    void expect_kw(const char* kw) {
        if (!match_kw(kw)) {
            throw std::runtime_error(std::string("Expected SQL keyword ") + kw + ", got " +
                                     peek().text);
        }
    }
    std::string expect_ident() {
        if (peek().kind != TokKind::IDENT) {
            throw std::runtime_error("Expected identifier, got: " + peek().text);
        }
        return consume().text;
    }
    void expect(TokKind k, const char* msg) {
        if (!match(k)) throw std::runtime_error(msg);
    }

    static bool is_clause_kw(const std::string& u) {
        return u == "FROM" || u == "WHERE" || u == "GROUP" || u == "HAVING" || u == "ORDER" ||
               u == "LIMIT" || u == "INNER" || u == "LEFT" || u == "JOIN" || u == "ASOF" ||
               u == "ON" || u == "WITHIN" || u == "AND" || u == "OR" || u == "ASC" || u == "DESC";
    }

    std::string parse_optional_alias() {
        if (match_kw("AS")) {
            return expect_ident();
        }
        if (peek().kind == TokKind::IDENT && !is_clause_kw(peek().upper)) {
            return consume().text;
        }
        return "";
    }

    bool is_join_start() const {
        return check_kw("JOIN") || check_kw("INNER") || check_kw("LEFT") || check_kw("ASOF");
    }

    std::vector<SelectItem> parse_select_list() {
        std::vector<SelectItem> items;
        do {
            SelectItem item;
            if (match(TokKind::STAR)) {
                item.is_star = true;
            } else if (peek().kind == TokKind::IDENT && peek(1).kind == TokKind::DOT &&
                       peek(2).kind == TokKind::STAR) {
                item.is_star = true;
                item.star_table = consume().text;
                consume();  // .
                consume();  // *
            } else {
                item.expr = parse_or();
                if (match_kw("AS")) {
                    item.alias = expect_ident();
                } else if (peek().kind == TokKind::IDENT && !is_clause_kw(peek().upper)) {
                    item.alias = consume().text;
                } else if (item.expr->kind == Expr::Kind::COLUMN_REF) {
                    item.alias = item.expr->col_name;
                }
            }
            items.push_back(std::move(item));
        } while (match(TokKind::COMMA));
        return items;
    }

    void extract_join_conds(const ExprPtr& e, JoinClause& jc, bool is_asof) {
        if (!e) return;
        if (e->kind == Expr::Kind::LOGIC && e->logic_op == LogicOp::AND) {
            extract_join_conds(e->left, jc, is_asof);
            extract_join_conds(e->right, jc, is_asof);
            return;
        }
        if (e->kind == Expr::Kind::CMP && e->left->kind == Expr::Kind::COLUMN_REF &&
            e->right->kind == Expr::Kind::COLUMN_REF) {
            const auto& lc = e->left;
            const auto& rc = e->right;
            if (e->cmp_op == CmpOp::EQ) {
                JoinClause::KeyPair kp;
                kp.left_table = lc->table_alias;
                kp.left_col = lc->col_name;
                kp.right_table = rc->table_alias;
                kp.right_col = rc->col_name;
                jc.eq_keys.push_back(std::move(kp));
                return;
            }
            if (is_asof && (e->cmp_op == CmpOp::GE || e->cmp_op == CmpOp::GT ||
                            e->cmp_op == CmpOp::LE || e->cmp_op == CmpOp::LT)) {
                jc.asof_left_table = lc->table_alias;
                jc.asof_left_col = lc->col_name;
                jc.asof_right_table = rc->table_alias;
                jc.asof_right_col = rc->col_name;
                jc.asof_op = e->cmp_op;
                return;
            }
        }
        throw std::runtime_error("Unsupported JOIN ON predicate");
    }

    JoinClause parse_join() {
        JoinClause jc;
        bool is_asof = false;
        if (match_kw("ASOF")) {
            is_asof = true;
            if (match_kw("LEFT")) {
                jc.kind = JoinKind::ASOF_LEFT;
            } else {
                match_kw("INNER");
                jc.kind = JoinKind::ASOF_INNER;
            }
            expect_kw("JOIN");
        } else if (match_kw("LEFT")) {
            match_kw("OUTER");
            expect_kw("JOIN");
            jc.kind = JoinKind::LEFT;
        } else {
            match_kw("INNER");
            expect_kw("JOIN");
            jc.kind = JoinKind::INNER;
        }

        jc.right_table = expect_ident();
        jc.right_alias = parse_optional_alias();
        expect_kw("ON");
        ExprPtr on_expr = parse_or();
        extract_join_conds(on_expr, jc, is_asof);

        if (is_asof && match_kw("WITHIN")) {
            if (peek().kind != TokKind::STR_LIT) {
                throw std::runtime_error("Expected interval string after WITHIN");
            }
            jc.within_ns = parse_interval_ns(consume().text);
        }
        return jc;
    }

    ExprPtr parse_or() {
        auto lhs = parse_and();
        while (match_kw("OR")) {
            lhs = Expr::make_logic(LogicOp::OR, std::move(lhs), parse_and());
        }
        return lhs;
    }

    ExprPtr parse_and() {
        auto lhs = parse_not();
        while (match_kw("AND")) {
            lhs = Expr::make_logic(LogicOp::AND, std::move(lhs), parse_not());
        }
        return lhs;
    }

    ExprPtr parse_not() {
        if (match_kw("NOT")) {
            return Expr::make_not(parse_not());
        }
        return parse_predicate();
    }

    ExprPtr parse_predicate() {
        auto lhs = parse_arith();
        if (match_kw("IS")) {
            bool is_not = match_kw("NOT");
            expect_kw("NULL");
            return Expr::make_is_null(std::move(lhs), is_not);
        }
        if (match_kw("BETWEEN")) {
            auto lo = parse_arith();
            expect_kw("AND");
            auto hi = parse_arith();
            return Expr::make_between(std::move(lhs), std::move(lo), std::move(hi));
        }
        if (match_kw("IN")) {
            expect(TokKind::LPAREN, "Expected '(' after IN");
            std::vector<Value> vals;
            do {
                auto v = parse_arith();
                if (v->kind == Expr::Kind::UNARY_NEG && v->child->kind == Expr::Kind::LITERAL) {
                    Value lit = v->child->literal;
                    if (lit.type == ColumnType::INT64) lit.i64 = -lit.i64;
                    if (lit.type == ColumnType::FLOAT64) lit.f64 = -lit.f64;
                    vals.push_back(std::move(lit));
                } else if (v->kind == Expr::Kind::LITERAL) {
                    vals.push_back(v->literal);
                } else {
                    throw std::runtime_error("IN list requires constant literals");
                }
            } while (match(TokKind::COMMA));
            expect(TokKind::RPAREN, "Expected ')' after IN list");
            return Expr::make_in(std::move(lhs), std::move(vals));
        }

        CmpOp op;
        if (match(TokKind::EQ)) op = CmpOp::EQ;
        else if (match(TokKind::NE)) op = CmpOp::NE;
        else if (match(TokKind::LT)) op = CmpOp::LT;
        else if (match(TokKind::LE)) op = CmpOp::LE;
        else if (match(TokKind::GT)) op = CmpOp::GT;
        else if (match(TokKind::GE)) op = CmpOp::GE;
        else return lhs;

        auto rhs = parse_arith();
        return Expr::make_cmp(op, std::move(lhs), std::move(rhs));
    }

    ExprPtr parse_arith() {
        auto lhs = parse_term();
        while (peek().kind == TokKind::PLUS || peek().kind == TokKind::MINUS) {
            ArithOp op = match(TokKind::PLUS) ? ArithOp::ADD : (consume(), ArithOp::SUB);
            lhs = Expr::make_arith(op, std::move(lhs), parse_term());
        }
        return lhs;
    }

    ExprPtr parse_term() {
        auto lhs = parse_unary();
        while (peek().kind == TokKind::STAR || peek().kind == TokKind::SLASH) {
            ArithOp op = match(TokKind::STAR) ? ArithOp::MUL : (consume(), ArithOp::DIV);
            lhs = Expr::make_arith(op, std::move(lhs), parse_unary());
        }
        return lhs;
    }

    ExprPtr parse_unary() {
        if (match(TokKind::MINUS)) {
            auto sub = parse_unary();
            if (sub->kind == Expr::Kind::LITERAL && !sub->literal.is_null) {
                if (sub->literal.type == ColumnType::INT64 ||
                    sub->literal.type == ColumnType::TIMESTAMP_NS) {
                    sub->literal.i64 = -sub->literal.i64;
                    return sub;
                }
                if (sub->literal.type == ColumnType::FLOAT64) {
                    sub->literal.f64 = -sub->literal.f64;
                    return sub;
                }
            }
            return Expr::make_neg(std::move(sub));
        }
        match(TokKind::PLUS);
        return parse_primary();
    }

    ExprPtr parse_primary() {
        if (match(TokKind::LPAREN)) {
            auto inner = parse_or();
            expect(TokKind::RPAREN, "Expected ')'");
            return inner;
        }
        if (peek().kind == TokKind::INT_LIT) {
            return Expr::make_lit(Value::make_i64(std::stoll(consume().text)));
        }
        if (peek().kind == TokKind::FLOAT_LIT) {
            return Expr::make_lit(Value::make_f64(std::stod(consume().text)));
        }
        if (peek().kind == TokKind::STR_LIT) {
            return Expr::make_lit(Value::make_str(consume().text));
        }
        if (match_kw("NULL")) {
            return Expr::make_lit(Value::make_null());
        }
        if (match_kw("TRUE")) {
            return Expr::make_lit(Value::make_bool(true));
        }
        if (match_kw("FALSE")) {
            return Expr::make_lit(Value::make_bool(false));
        }
        if (match_kw("TIMESTAMP")) {
            if (peek().kind != TokKind::STR_LIT) {
                throw std::runtime_error("Expected string literal after TIMESTAMP");
            }
            return Expr::make_lit(Value::make_ts(parse_timestamp_ns(consume().text)));
        }

        std::string id = expect_ident();
        if (match(TokKind::LPAREN)) {
            std::string fn = to_upper(id);
            if (fn == "TIME_BUCKET") {
                if (peek().kind != TokKind::STR_LIT) {
                    throw std::runtime_error("time_bucket first arg must be interval string");
                }
                int64_t interval_ns = parse_interval_ns(consume().text);
                expect(TokKind::COMMA, "Expected ',' in time_bucket");
                auto ts_expr = parse_arith();
                expect(TokKind::RPAREN, "Expected ')' in time_bucket");
                return Expr::make_time_bucket(interval_ns, std::move(ts_expr));
            }
            if (fn == "COUNT") {
                if (match(TokKind::STAR)) {
                    expect(TokKind::RPAREN, "Expected ')' after COUNT(*)");
                    return Expr::make_agg(AggFunc::COUNT_STAR, nullptr);
                }
                auto arg = parse_arith();
                expect(TokKind::RPAREN, "Expected ')' in COUNT");
                return Expr::make_agg(AggFunc::COUNT, std::move(arg));
            }
            if (fn == "SUM" || fn == "MIN" || fn == "MAX" || fn == "AVG" ||
                fn == "STDDEV" || fn == "STDDEV_SAMP") {
                auto arg = parse_arith();
                expect(TokKind::RPAREN, "Expected ')' in aggregate call");
                AggFunc af = AggFunc::SUM;
                if (fn == "MIN") af = AggFunc::MIN;
                else if (fn == "MAX") af = AggFunc::MAX;
                else if (fn == "AVG") af = AggFunc::AVG;
                else if (fn == "STDDEV" || fn == "STDDEV_SAMP") af = AggFunc::STDDEV;
                return Expr::make_agg(af, std::move(arg));
            }
            if (fn == "EMA" || fn == "ROLLING_STDDEV" || fn == "Z_SCORE") {
                auto arg = parse_arith();
                double param = 10.0;
                if (match(TokKind::COMMA)) {
                    auto pexpr = parse_arith();
                    if (pexpr->kind != Expr::Kind::LITERAL) {
                        throw std::runtime_error("Window parameter must be numeric literal");
                    }
                    param = pexpr->literal.as_double();
                }
                expect(TokKind::RPAREN, "Expected ')' in window function");
                WindowFunc wf = WindowFunc::EMA;
                if (fn == "ROLLING_STDDEV") wf = WindowFunc::ROLLING_STDDEV;
                else if (fn == "Z_SCORE") wf = WindowFunc::Z_SCORE;
                return Expr::make_window(wf, std::move(arg), param);
            }
            throw std::runtime_error("Unknown SQL function: " + id);
        }

        if (match(TokKind::DOT)) {
            std::string col = expect_ident();
            return Expr::make_col(std::move(id), std::move(col));
        }
        return Expr::make_col("", std::move(id));
    }
};

}  // namespace

SelectQuery SqlAdapter::parse(std::string_view sql) {
    auto toks = tokenize(sql);
    return Parser(std::move(toks)).parse_query();
}

}  // namespace chronovec
