#[macro_use]
extern crate afl;

mod model;

fn main() {
    fuzz!(|data: &[u8]| {
        model::check(data);
    });
}
