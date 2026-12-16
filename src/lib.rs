use bevy::app::{App, Plugin};

pub mod common;
mod driver;
mod test;

pub struct QuicDriverPlugin;

impl Plugin for QuicDriverPlugin {
    fn build(&self, app: &mut App) {
        todo!()
    }
}
