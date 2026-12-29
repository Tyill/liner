#[macro_export]
macro_rules! print_error {
    ($arg:expr) => {{
        let line = format!("Error {}:{}: {}", file!(), line!(), $arg);
        $crate::log::emit_error_line(&line);
    }};
}

// The debug version
#[cfg(feature = "liner_debug")]
#[macro_export]
macro_rules! print_debug {
    ($arg:expr) => {
        println!("Debug {}:{}: {}", file!(), line!(), $arg)
    };
    ($fmt:expr, $( $args:expr ),+ $(,)?) => {
        println!("Debug {}:{}: {}", file!(), line!(), format!($fmt, $( $args ),+))
    };
}

// Non-debug version
#[cfg(not(feature = "liner_debug"))]
#[macro_export]
macro_rules! print_debug {
    ($( $args:expr ),*) => {};
}
