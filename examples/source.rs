//! Private software graph only. No devices or control ports.
use anyhow::Result;
use pipewire as pw;
use pw::{
    buffer::ndarray,
    filter::{FilterFlags, FilterPortFlags, FilterRc},
    properties::properties,
    spa::{buffer::meta::MetaHeader, utils::Direction},
};
use record_stream::{Element, Profile};

fn main() -> Result<()> {
    let selected = std::env::args().nth(1).expect("grid or trace");
    pw::init();
    let mainloop = pw::main_loop::MainLoopRc::new(None)?;
    let context = pw::context::ContextRc::new(&mainloop, None)?;
    let core = context.connect_rc(Some(
        properties! { *pw::keys::REMOTE_NAME => "recorder-test" },
    ))?;
    let profile: Profile = serde_json::from_str(include_str!("two-feeds.json"))?;
    let mut listeners = Vec::new();
    for route in profile.feeds {
        if route.name != selected {
            continue;
        }
        let name = format!("source.{}", route.name);
        let filter = FilterRc::new(
            core.clone(),
            &name,
            properties! {
                *pw::keys::NODE_NAME => name.as_str(),
                *pw::keys::NODE_ALWAYS_PROCESS => "true",
                "node.want-driver" => "true",
                *pw::keys::NODE_GROUP => "pipewire.dummy",
            },
        )?;
        let params = route.parameters()?;
        let port = filter.add_port(
            Direction::Output,
            FilterPortFlags::MAP_BUFFERS,
            properties! { *pw::keys::PORT_NAME => "output" },
            &mut params.pods(),
        )?;
        let mut seq = 0u64;
        let mut skip = false;
        let format = route.format()?;
        let listener = filter
            .add_local_listener_with_user_data(port)
            .process(move |_, port, _| {
                if matches!(route.element, Element::F32) {
                    skip = !skip;
                    if skip {
                        return;
                    }
                }
                let Some(mut buf) = port.dequeue_buffer() else {
                    return;
                };
                seq += 1;
                if let Some(header) = buf.find_meta_mut::<MetaHeader>() {
                    header.set_seq(seq);
                    header.set_pts(1000 * seq as i64);
                    header.set_dts_offset(-1);
                }
                match route.element {
                    Element::U16 => {
                        if let Ok(values) = ndarray::output::<u16, _>(&mut buf, &format) {
                            values.copy_from_slice(&[1, 2, 3, 4, 5, 65535]);
                        }
                    }
                    Element::F32 => {
                        if let Ok(values) = ndarray::output::<f32, _>(&mut buf, &format) {
                            values.copy_from_slice(&[f32::from_bits(0x7fc00023), -0.0, 1.0]);
                        }
                    }
                    _ => {}
                }
            })
            .register()?;
        filter.connect(FilterFlags::empty(), &mut [])?;
        listeners.push(listener);
    }
    mainloop.run();
    Ok(())
}
