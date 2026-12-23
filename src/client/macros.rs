macro_rules! client_ok {
    ($self:expr) => {
        set_ok($self.client_id)
    };
}

macro_rules! client_fail {
    ($self:expr, $code:expr, $msg:expr $(,)?) => {
        set_fail($self.client_id, $code, $msg)
    };
}
