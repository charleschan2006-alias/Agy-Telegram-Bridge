fn main() {
    let code = match tinyatb::main_entry() {
        Ok(code) => code,
        Err(error) => {
            eprintln!("{}", tinyatb::render_error_envelope(&error));
            1
        }
    };
    std::process::exit(code);
}
