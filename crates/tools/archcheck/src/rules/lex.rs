//! Rust source as nested groups of tokens with their lines.
//!
//! A rule that reads tokens rather than a syntax tree also sees macro bodies
//! and code under a `cfg` that no build of this machine compiles.

/// One token, or a delimited group of them.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Tree {
    Ident(String, usize),
    Punct(char, usize),
    /// A string literal's text, without quotes or prefix.
    Str(String, usize),
    /// A number or character literal, or a lifetime.
    Other(usize),
    /// The opening delimiter, the contents and the opening line.
    Group(char, Vec<Tree>, usize),
}

impl Tree {
    pub(crate) fn ident(&self) -> Option<&str> {
        match self {
            Self::Ident(name, _) => Some(name),
            _ => None,
        }
    }

    pub(crate) fn is_punct(&self, punct: char) -> bool {
        matches!(self, Self::Punct(found, _) if *found == punct)
    }

    pub(crate) fn group(&self, delimiter: char) -> Option<&[Tree]> {
        match self {
            Self::Group(found, trees, _) if *found == delimiter => Some(trees),
            _ => None,
        }
    }
}

const KEYWORDS: &[&str] = &[
    "Self", "abstract", "as", "async", "await", "become", "box", "break", "const", "continue",
    "crate", "do", "dyn", "else", "enum", "extern", "false", "final", "fn", "for", "gen", "if",
    "impl", "in", "let", "loop", "macro", "match", "mod", "move", "mut", "override", "priv", "pub",
    "ref", "return", "self", "static", "struct", "super", "trait", "true", "try", "type", "typeof",
    "union", "unsafe", "unsized", "use", "virtual", "where", "while", "yield",
];

struct Lexer<'a> {
    chars: std::iter::Peekable<std::str::Chars<'a>>,
    line: usize,
}

impl Lexer<'_> {
    fn bump(&mut self) -> Option<char> {
        let next = self.chars.next();
        if next == Some('\n') {
            self.line += 1;
        }
        next
    }

    fn peek(&mut self) -> Option<char> {
        self.chars.peek().copied()
    }

    fn peek_second(&self) -> Option<char> {
        self.chars.clone().nth(1)
    }

    fn line_comment(&mut self) {
        while self.peek().is_some_and(|c| c != '\n') {
            self.bump();
        }
    }

    fn block_comment(&mut self) {
        let mut depth = 1_usize;
        while depth > 0 {
            match self.bump() {
                Some('/') if self.peek() == Some('*') => {
                    self.bump();
                    depth += 1;
                }
                Some('*') if self.peek() == Some('/') => {
                    self.bump();
                    depth -= 1;
                }
                Some(_) => {}
                None => return,
            }
        }
    }

    /// The text up to the closing quote, the opening one already taken.
    fn quoted(&mut self, quote: char) -> String {
        let mut text = String::new();
        while let Some(c) = self.bump() {
            match c {
                '\\' => {
                    text.push(c);
                    text.extend(self.bump());
                }
                c if c == quote => break,
                c => text.push(c),
            }
        }
        text
    }

    /// A raw string after its `r`: hashes, then the quoted text.
    fn raw(&mut self) -> String {
        let mut hashes = 0;
        while self.peek() == Some('#') {
            self.bump();
            hashes += 1;
        }
        self.bump();
        let mut text = String::new();
        while let Some(c) = self.bump() {
            if c == '"'
                && self
                    .chars
                    .clone()
                    .take(hashes)
                    .filter(|&c| c == '#')
                    .count()
                    == hashes
            {
                for _ in 0..hashes {
                    self.bump();
                }
                break;
            }
            text.push(c);
        }
        text
    }

    fn word(&mut self, first: char) -> String {
        let mut word = String::from(first);
        while let Some(c) = self.peek().filter(|&c| c == '_' || c.is_alphanumeric()) {
            word.push(c);
            self.bump();
        }
        word
    }

    /// A word, or the literal or raw identifier it prefixes.
    fn worded(&mut self, first: char, line: usize) -> Tree {
        let word = self.word(first);
        match (word.as_str(), self.peek()) {
            ("b" | "c", Some('"')) => {
                self.bump();
                Tree::Str(self.quoted('"'), line)
            }
            ("b", Some('\'')) => {
                self.bump();
                self.quoted('\'');
                Tree::Other(line)
            }
            ("r" | "br" | "cr", Some('"')) => Tree::Str(self.raw(), line),
            ("r" | "br" | "cr", Some('#')) if matches!(self.peek_second(), Some('#' | '"')) => {
                Tree::Str(self.raw(), line)
            }
            ("r", Some('#')) => {
                self.bump();
                let first = self.bump().unwrap_or('_');
                let name = self.word(first);
                // A raw keyword keeps its prefix, so no rule takes it for one.
                if KEYWORDS.contains(&name.as_str()) {
                    Tree::Ident(format!("r#{name}"), line)
                } else {
                    Tree::Ident(name, line)
                }
            }
            _ => Tree::Ident(word, line),
        }
    }

    /// The trees up to `close`, or to the end of the text without one.
    fn trees(&mut self, close: Option<char>) -> Vec<Tree> {
        let mut trees = Vec::new();
        while let Some(c) = self.peek() {
            let line = self.line;
            self.bump();
            let tree = match c {
                c if c.is_whitespace() => continue,
                '/' if self.peek() == Some('/') => {
                    self.line_comment();
                    continue;
                }
                '/' if self.peek() == Some('*') => {
                    self.bump();
                    self.block_comment();
                    continue;
                }
                '"' => Tree::Str(self.quoted('"'), line),
                // `'a'` and `'\n'` are characters; `'a` is a lifetime.
                '\'' => {
                    if self.peek() == Some('\\') || self.peek_second() == Some('\'') {
                        self.quoted('\'');
                    } else if let Some(first) = self.bump() {
                        self.word(first);
                    }
                    Tree::Other(line)
                }
                '(' => Tree::Group(c, self.trees(Some(')')), line),
                '[' => Tree::Group(c, self.trees(Some(']')), line),
                '{' => Tree::Group(c, self.trees(Some('}')), line),
                ')' | ']' | '}' if close == Some(c) => return trees,
                c if c.is_ascii_digit() => {
                    self.word(c);
                    Tree::Other(line)
                }
                c if c == '_' || c.is_alphabetic() => self.worded(c, line),
                c => Tree::Punct(c, line),
            };
            trees.push(tree);
        }
        trees
    }
}

/// The trees of a source file.
pub(crate) fn trees(text: &str) -> Vec<Tree> {
    Lexer {
        chars: text.trim_start_matches('\u{feff}').chars().peekable(),
        line: 1,
    }
    .trees(None)
}
