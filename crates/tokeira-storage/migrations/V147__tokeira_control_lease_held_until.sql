ALTER TABLE tokeira_control_lease ADD COLUMN IF NOT EXISTS held_until TIMESTAMPTZ;
