//! Function token fingerprints ignore layout and documentation, not executable
//! tokens. Whole-file parsing also avoids matching a function name inside a string.

use proc_macro2::{Delimiter, TokenStream, TokenTree};

use super::{LedgerError, digest, invalid};

fn normalized(stream: TokenStream) -> String {
    let tokens: Vec<_> = stream.into_iter().collect();
    let mut output = String::new();
    let mut index = 0;
    while index < tokens.len() {
        let attribute = index
            + 1
            + usize::from(
                matches!(tokens.get(index + 1), Some(TokenTree::Punct(p)) if p.as_char() == '!'),
            );
        if matches!(&tokens[index], TokenTree::Punct(p) if p.as_char() == '#')
            && let Some(TokenTree::Group(group)) = tokens.get(attribute)
            && group.delimiter() == Delimiter::Bracket
            && matches!(group.stream().into_iter().next(), Some(TokenTree::Ident(i)) if i == "doc")
        {
            index = attribute + 1;
            continue;
        }
        let value = match &tokens[index] {
            TokenTree::Group(group) => {
                format!("{:?}[{}]", group.delimiter(), normalized(group.stream()))
            }
            token => token.to_string(),
        };
        // Length prefixes distinguish adjacent tokens without depending on the
        // pretty printer's whitespace or punctuation spacing.
        output.push_str(&format!("{}:{value}", value.len()));
        index += 1;
    }
    output
}

fn find(stream: TokenStream, name: &str, found: &mut Vec<String>) {
    let tokens: Vec<_> = stream.into_iter().collect();
    let mut boundary = 0;
    let mut index = 0;
    while index < tokens.len() {
        if matches!(&tokens[index], TokenTree::Ident(i) if i == "fn")
            && matches!(tokens.get(index + 1), Some(TokenTree::Ident(i)) if i == name)
            && let Some(end) = (index + 2..tokens.len()).find(
                |&i| matches!(&tokens[i], TokenTree::Group(g) if g.delimiter() == Delimiter::Brace),
            )
        {
            found.push(normalized(tokens[boundary..=end].iter().cloned().collect()));
            index = end + 1;
            boundary = index;
            continue;
        }
        match &tokens[index] {
            TokenTree::Group(group) if group.delimiter() == Delimiter::Brace => {
                find(group.stream(), name, found);
                boundary = index + 1;
            }
            TokenTree::Punct(p) if p.as_char() == ';' => boundary = index + 1,
            _ => {}
        }
        index += 1;
    }
}

/// Hash a uniquely named function's signature, attributes and body tokens.
/// Ambiguous leaf names fail closed rather than fingerprinting another method.
pub fn function_digest(source: &str, function: &str) -> Result<String, LedgerError> {
    let stream = source
        .parse()
        .map_err(|e| invalid(format!("Rust tokens: {e}")))?;
    let name = function
        .rsplit("::")
        .next()
        .expect("function has a leaf name");
    let mut found = Vec::new();
    find(stream, name, &mut found);
    if found.len() != 1 {
        return Err(invalid(format!(
            "expected one function {function}, found {}",
            found.len()
        )));
    }
    Ok(digest(found[0].as_bytes()))
}
