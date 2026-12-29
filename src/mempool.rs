use std::collections::btree_map;
use std::collections::BTreeMap;
use std::mem::MaybeUninit;
use std::ptr;

use crate::settings;

#[inline]
fn read_init_slice(src: &[MaybeUninit<u8>]) -> &[u8] {
    // Safety: callers only read ranges previously written via `write_num`/`write_data`.
    unsafe { std::slice::from_raw_parts(src.as_ptr().cast::<u8>(), src.len()) }
}

#[inline]
fn write_uninit_slice(dst: &mut [MaybeUninit<u8>], src: &[u8]) {
    assert_eq!(dst.len(), src.len());
    // Safety: `dst` and `src` do not overlap (`&mut` vs `&`) and have equal length.
    unsafe {
        ptr::copy_nonoverlapping(src.as_ptr(), dst.as_mut_ptr().cast::<u8>(), src.len());
    }
}

pub struct Mempool {
    buff: Vec<Box<[MaybeUninit<u8>]>>,
    // key: size, value: free positions. `alloc` scans the buckets from the requested size
    // up, so empty buckets in between are useless steps under the pool lock: a bucket is
    // dropped with its last free position — all but one, see `has_empty_bucket`.
    free_mem: BTreeMap<usize, Vec<usize>>,
    // An empty bucket is in the map. One is kept: a block just taken is often freed again
    // in the same size, and a dropped bucket costs a map insert to bring back. The next
    // bucket to empty is dropped, so the scan steps over one empty bucket at most.
    has_empty_bucket: bool,
    free_len: usize,
    free_count: usize,
    // Reused by `check_free_mem` to sort free blocks and collect glued runs without heap
    // allocations under the pool lock.
    free_pos_scratch: Vec<(usize, usize)>,
    glued_scratch: Vec<(usize, usize)>,
}

impl Default for Mempool {
    fn default() -> Self {
        Self::new()
    }
}

impl Mempool {
    pub fn new() -> Mempool {
        Mempool {
            buff: Vec::new(),
            free_mem: BTreeMap::new(),
            has_empty_bucket: false,
            free_len: 0,
            free_count: 0,
            free_pos_scratch: Vec::new(),
            glued_scratch: Vec::new(),
        }
    }
    pub fn alloc(&mut self, req_size: usize) -> (usize, usize) {
        // The smallest free block that fits, its last free position.
        let found = {
            let mut sizes = self.free_mem.range_mut(req_size..);
            let bucket = if self.has_empty_bucket {
                sizes.find(|(_, positions)| !positions.is_empty())
            } else {
                sizes.next()
            };
            bucket.map(|(&length, positions)| {
                let pos = positions.pop().unwrap();
                (length, pos, positions.is_empty())
            })
        };
        let Some((length, pos, emptied)) = found else {
            return self.new_mem(req_size);
        };
        let mut reused_bucket = None;
        if emptied {
            // The size of a split block has no free positions left: the block is now the
            // request and its tail. An exact fit leaves its bucket empty: one such
            // bucket is kept (see `has_empty_bucket`), the next one is dropped.
            if length > req_size {
                reused_bucket = self.free_mem.remove(&length);
            } else if self.has_empty_bucket {
                self.free_mem.remove(&length);
            } else {
                self.has_empty_bucket = true;
            }
        }
        let endlen = length - req_size;
        if endlen > 0 {
            // We split a free block of size `length` into:
            // - an allocated block of size `req_size`
            // - a free tail block of size `endlen`
            match reused_bucket {
                Some(mut bucket) => match self.free_mem.entry(endlen) {
                    btree_map::Entry::Vacant(e) => {
                        bucket.push(pos + req_size);
                        e.insert(bucket);
                    }
                    btree_map::Entry::Occupied(e) => {
                        let positions = e.into_mut();
                        if positions.is_empty() {
                            // The bucket `alloc` kept empty: there is none left.
                            self.has_empty_bucket = false;
                        }
                        positions.push(pos + req_size);
                    }
                },
                None => self.free_mem_insert_pos(endlen, pos + req_size),
            }
        }
        self.free_mem_len_decrease(req_size);
        (pos, req_size)
    }
    fn new_mem(&mut self, req_size: usize) -> (usize, usize) {
        if self.free_len > req_size {
            if let Some(fm) = self.check_free_mem(req_size) {
                self.free_mem_len_decrease(req_size);
                return fm;
            }
        }
        let csz = self.buff.len() * settings::MEMPOOL_CHUNK_SIZE_BYTE;
        let chunks = req_size.div_ceil(settings::MEMPOOL_CHUNK_SIZE_BYTE);
        for _ in 0..chunks {
            self.buff
                .push(Box::new_uninit_slice(settings::MEMPOOL_CHUNK_SIZE_BYTE));
        }
        let endlen = chunks * settings::MEMPOOL_CHUNK_SIZE_BYTE - req_size;
        if endlen > 0 {
            let nsz = self.buff.len() * settings::MEMPOOL_CHUNK_SIZE_BYTE;
            self.free_mem_insert_pos(endlen, nsz - endlen);
            self.free_len += endlen;
        }
        (csz, req_size)
    }
    /// Glues runs of adjacent free blocks; with `req_size > 0` also reserves one glued block
    /// for a request that no free block fits.
    ///
    /// The pieces to glue are found first and dropped from the lists of positions in one pass
    /// each: a search per piece made this quadratic in the number of free blocks of one size,
    /// all under the pool lock.
    fn check_free_mem(&mut self, req_size: usize) -> Option<(usize, usize)> {
        let csz = self.buff.len() * settings::MEMPOOL_CHUNK_SIZE_BYTE;
        if self.free_len < req_size
            || (self.free_len - req_size)
                < (settings::MEMPOOL_MIN_PERCENT_FOR_COMPRESS * csz as f32) as usize
        {
            return None;
        }
        // The bucket `alloc` keeps empty is dropped here: the pass below takes free
        // positions out of the buckets without looking at the flag.
        if self.has_empty_bucket {
            self.free_mem.retain(|_, positions| !positions.is_empty());
            self.has_empty_bucket = false;
        }
        // Free blocks sorted by position: (position, length).
        let mut free_pos = std::mem::take(&mut self.free_pos_scratch);
        free_pos.clear();
        let mut free_len_sum = 0;
        for (&len, positions) in &self.free_mem {
            for &pos in positions {
                free_pos.push((pos, len));
                free_len_sum += len;
            }
        }
        free_pos.sort_unstable_by_key(|&(pos, _)| pos);
        self.free_len = free_len_sum;
        // Runs of two or more adjacent blocks: (start, length).
        let mut glued = std::mem::take(&mut self.glued_scratch);
        glued.clear();
        let mut run: Option<(usize, usize, usize)> = None;
        for &(pos, len) in &free_pos {
            match run {
                Some((start, total, pieces)) if start + total == pos => {
                    run = Some((start, total + len, pieces + 1))
                }
                Some((start, total, pieces)) => {
                    if pieces > 1 {
                        glued.push((start, total));
                    }
                    run = Some((pos, len, 1));
                }
                None => run = Some((pos, len, 1)),
            }
        }
        if let Some((start, total, pieces)) = run {
            if pieces > 1 {
                glued.push((start, total));
            }
        }
        let is_glued = |pos: usize| {
            let i = glued.partition_point(|&(start, _)| start <= pos);
            i > 0 && pos < glued[i - 1].0 + glued[i - 1].1
        };
        if !glued.is_empty() {
            self.free_mem.retain(|_, positions| {
                positions.retain(|pos| !is_glued(*pos));
                !positions.is_empty()
            });
        }
        let mut min_free_len = 0;
        for &(_, len) in &glued {
            if len >= req_size && (len < min_free_len || min_free_len == 0) {
                min_free_len = len;
            }
        }
        let mut has_req_mem = false;
        let mut req_pos = 0;
        for &(pos, len) in &glued {
            if !has_req_mem && req_size > 0 && len == min_free_len && min_free_len >= req_size {
                let endlen = len - req_size;
                if endlen > 0 {
                    self.free_mem_insert_pos(endlen, pos + req_size);
                }
                req_pos = pos;
                has_req_mem = true;
            } else {
                self.free_mem_insert_pos(len, pos);
            }
        }
        self.free_pos_scratch = free_pos;
        self.glued_scratch = glued;
        let buff_len_bytes = self.buff.len() * settings::MEMPOOL_CHUNK_SIZE_BYTE;
        if buff_len_bytes > 0
            && self.free_len
                > (settings::MEMPOOL_MIN_PERCENT_FOR_RESIZE * buff_len_bytes as f32) as usize
            && buff_len_bytes > settings::MEMPOOL_OVER_SIZE_MB * 1024 * 1024
        {
            let reserved_end = if has_req_mem { req_pos + req_size } else { 0 };
            let _ = self.shrink_free_tail(buff_len_bytes, reserved_end, has_req_mem);
        }
        if has_req_mem {
            Some((req_pos, req_size))
        } else {
            None
        }
    }

    /// The defragmentation before the pieces to glue were marked first: it searches the list of
    /// positions for every piece it drops. Kept as the reference for
    /// `defragmentation_gives_what_the_reference_one_does`.
    #[cfg(test)]
    fn check_free_mem_reference(&mut self, req_size: usize) -> Option<(usize, usize)> {
        let csz = self.buff.len() * settings::MEMPOOL_CHUNK_SIZE_BYTE;
        if self.free_len < req_size
            || (self.free_len - req_size)
                < (settings::MEMPOOL_MIN_PERCENT_FOR_COMPRESS * csz as f32) as usize
        {
            return None;
        }
        let mut free_len_all = 0;
        let mut free_mem_pos: BTreeMap<usize, usize> = BTreeMap::new(); // pos, len
        for (len, positions) in &self.free_mem {
            for pos in positions {
                free_mem_pos.insert(*pos, *len);
                free_len_all += *len;
            }
        }
        self.free_len = free_len_all; // на всякий обновим
                                      // The bucket `alloc` keeps empty is dropped here, as the current one drops it.
        if self.has_empty_bucket {
            self.free_mem.retain(|_, positions| !positions.is_empty());
            self.has_empty_bucket = false;
        }
        let mut min_free_len: usize = 0;
        let mut free_mem: Vec<(usize, usize)> = Vec::new();
        {
            let mut prev_free_len: usize = 0;
            let mut start_free_pos: usize = 0;
            let mut new_free_len: usize = 0;
            let mut count = 0;
            let len = free_mem_pos.len();
            for m in free_mem_pos {
                let (free_pos, free_len) = m;
                let has_new_len = start_free_pos + new_free_len == free_pos && count > 0;
                if has_new_len {
                    if new_free_len == prev_free_len {
                        if let Some(index) = self.free_mem[&prev_free_len]
                            .iter()
                            .position(|v| *v == start_free_pos)
                        {
                            self.free_mem_remove_pos(prev_free_len, index);
                        }
                    }
                    if let Some(index) =
                        self.free_mem[&free_len].iter().position(|v| *v == free_pos)
                    {
                        self.free_mem_remove_pos(free_len, index);
                    }
                    new_free_len += free_len;
                    count += 1;
                    if count < len {
                        continue;
                    }
                }
                if new_free_len > prev_free_len {
                    if new_free_len >= req_size
                        && (new_free_len < min_free_len || min_free_len == 0)
                    {
                        min_free_len = new_free_len;
                    }
                    free_mem.push((start_free_pos, new_free_len));
                }
                start_free_pos = free_pos;
                prev_free_len = free_len;
                new_free_len = free_len;
                count += 1;
            }
        }
        let mut has_req_mem = false;
        let mut req_pos: usize = 0;
        for m in free_mem {
            let (free_pos, free_len) = m;
            if !has_req_mem && req_size > 0 && free_len == min_free_len && min_free_len >= req_size
            {
                let endlen = free_len - req_size;
                if endlen > 0 {
                    self.free_mem_insert_pos(endlen, free_pos + req_size);
                }
                req_pos = free_pos;
                has_req_mem = true;
            } else {
                self.free_mem_insert_pos(free_len, free_pos);
            }
        }
        let buff_len_bytes = self.buff.len() * settings::MEMPOOL_CHUNK_SIZE_BYTE;
        if buff_len_bytes > 0
            && self.free_len
                > (settings::MEMPOOL_MIN_PERCENT_FOR_RESIZE * buff_len_bytes as f32) as usize
            && buff_len_bytes > settings::MEMPOOL_OVER_SIZE_MB * 1024 * 1024
        {
            let reserved_end = if has_req_mem { req_pos + req_size } else { 0 };
            let _ = self.shrink_free_tail(buff_len_bytes, reserved_end, has_req_mem);
        }
        if has_req_mem {
            Some((req_pos, req_size))
        } else {
            None
        }
    }
    fn free_mem_insert_pos(&mut self, free_len: usize, free_pos: usize) {
        match self.free_mem.entry(free_len) {
            btree_map::Entry::Vacant(e) => {
                e.insert(vec![free_pos]);
            }
            btree_map::Entry::Occupied(e) => {
                let positions = e.into_mut();
                if positions.is_empty() {
                    // The bucket `alloc` kept empty: there is none left.
                    self.has_empty_bucket = false;
                }
                positions.push(free_pos);
            }
        }
    }
    fn free_mem_remove_pos(&mut self, free_len: usize, index: usize) {
        let positions = self.free_mem.get_mut(&free_len).unwrap();
        positions.swap_remove(index);
        if positions.is_empty() {
            self.free_mem.remove(&free_len);
        }
    }
    fn free_mem_len_decrease(&mut self, req_size: usize) {
        if self.free_len >= req_size {
            self.free_len -= req_size;
        } else {
            self.free_len = 0;
        }
    }
    pub fn free(&mut self, pos: usize, length: usize) {
        if length == 0 {
            return;
        }
        // A bucket is gone once its last free block is taken or glued, while
        // same-sized allocations are still live: `free` makes it again.
        // No contains() — Message::freed already guards double-free; O(n) scan
        // on every free was hurting receive throughput under load.
        self.free_mem_insert_pos(length, pos);
        self.free_len += length;
        self.free_count += 1;
        if self.free_count > settings::MEMPOOL_FREE_COUNT_FOR_RESIZE {
            self.check_free_mem(0);
            self.free_count = 0;
        }
    }

    fn shrink_free_tail(
        &mut self,
        mut buff_len_bytes: usize,
        reserved_end: usize,
        has_req_mem: bool,
    ) -> usize {
        // Shrink tail blocks iteratively while possible.
        loop {
            // Search from the end (largest free_len first) to maximize shrink per step.
            let candidate = self
                .free_mem
                .iter()
                .rev()
                .find_map(|(&free_len, positions)| {
                    positions.iter().enumerate().find_map(|(index, &pos)| {
                        let ends_at_buffer = pos + free_len == buff_len_bytes;
                        if !ends_at_buffer {
                            return None;
                        }
                        let aligned = pos % settings::MEMPOOL_CHUNK_SIZE_BYTE == 0
                            && free_len % settings::MEMPOOL_CHUNK_SIZE_BYTE == 0;
                        if !aligned {
                            return None;
                        }
                        // Do not shrink away a region that intersects the reserved req block.
                        // It's safe to shrink only if the reserved block ends before this tail starts.
                        if has_req_mem && reserved_end > pos {
                            return None;
                        }
                        Some((free_len, index, pos))
                    })
                });

            let Some((free_len, index, pos)) = candidate else {
                break;
            };
            let new_chunk_len = pos / settings::MEMPOOL_CHUNK_SIZE_BYTE;
            self.buff.truncate(new_chunk_len);

            // Remove the exact position from the current map.
            self.free_mem_remove_pos(free_len, index);
            self.free_mem_len_decrease(free_len);

            buff_len_bytes = self.buff.len() * settings::MEMPOOL_CHUNK_SIZE_BYTE;
        }
        buff_len_bytes
    }

    #[cfg(test)]
    fn shrink_free_tail_for_test(&mut self) {
        let buff_len_bytes = self.buff.len() * settings::MEMPOOL_CHUNK_SIZE_BYTE;
        let _ = self.shrink_free_tail(buff_len_bytes, 0, false);
    }

    #[cfg(test)]
    pub fn debug_free_len(&self) -> usize {
        self.free_len
    }

    #[cfg(test)]
    pub fn debug_free_count(&self) -> usize {
        self.free_count
    }

    pub fn write_num<T>(&mut self, pos: usize, value: T)
    where
        T: ToBeBytes,
    {
        let lpos = pos / settings::MEMPOOL_CHUNK_SIZE_BYTE;
        let offset = pos % settings::MEMPOOL_CHUNK_SIZE_BYTE;
        let bytes = value.to_be_bytes();
        let src = bytes.as_ref();

        if offset + std::mem::size_of::<T>() <= settings::MEMPOOL_CHUNK_SIZE_BYTE {
            let arr = &mut self.buff[lpos];
            write_uninit_slice(&mut arr[offset..offset + std::mem::size_of::<T>()], src);
        } else {
            let aleft = &mut self.buff[lpos];
            let left = settings::MEMPOOL_CHUNK_SIZE_BYTE - offset;
            write_uninit_slice(&mut aleft[offset..], &src[0..left]);

            let aright = &mut self.buff[lpos + 1];
            let right = std::mem::size_of::<T>() - left;
            write_uninit_slice(&mut aright[..right], &src[left..]);
        }
    }
    pub fn write_array(&mut self, pos: usize, value: &[u8]) {
        self.write_num(pos, value.len() as i32);
        self.write_data(pos + std::mem::size_of::<i32>(), value);
    }
    pub fn write_data(&mut self, pos: usize, value: &[u8]) {
        let mut cpos = pos;
        let mut clen = 0;
        while clen < value.len() {
            let lpos = cpos / settings::MEMPOOL_CHUNK_SIZE_BYTE;
            let offset = cpos % settings::MEMPOOL_CHUNK_SIZE_BYTE;

            let arr = &mut self.buff[lpos]; // может не попасть в один
            let wlen = (value.len() - clen).min(settings::MEMPOOL_CHUNK_SIZE_BYTE - offset);
            write_uninit_slice(&mut arr[offset..offset + wlen], &value[clen..clen + wlen]);

            cpos += settings::MEMPOOL_CHUNK_SIZE_BYTE - offset;
            clen += wlen;
        }
    }

    pub fn read_u64(&self, pos: usize) -> u64 {
        let lpos = pos / settings::MEMPOOL_CHUNK_SIZE_BYTE;
        let offset = pos % settings::MEMPOOL_CHUNK_SIZE_BYTE;

        if offset + std::mem::size_of::<u64>() <= settings::MEMPOOL_CHUNK_SIZE_BYTE {
            let arr = &self.buff[lpos];
            u64::from_be_bytes(
                read_init_slice(&arr[offset..offset + std::mem::size_of::<u64>()])
                    .try_into()
                    .unwrap(),
            )
        } else {
            let mut oarr = [0; 8];

            let aleft = &self.buff[lpos];
            let left = aleft.len() - offset;
            let right = std::mem::size_of::<u64>() - left;
            oarr[..left].copy_from_slice(read_init_slice(&aleft[offset..]));

            let aright = &self.buff[lpos + 1];
            oarr[left..].copy_from_slice(read_init_slice(&aright[..right]));

            u64::from_be_bytes(oarr)
        }
    }
    pub fn read_u32(&self, pos: usize) -> u32 {
        let lpos = pos / settings::MEMPOOL_CHUNK_SIZE_BYTE;
        let offset = pos % settings::MEMPOOL_CHUNK_SIZE_BYTE;

        if offset + std::mem::size_of::<u32>() <= settings::MEMPOOL_CHUNK_SIZE_BYTE {
            let arr = &self.buff[lpos];
            u32::from_be_bytes(
                read_init_slice(&arr[offset..offset + std::mem::size_of::<u32>()])
                    .try_into()
                    .unwrap(),
            )
        } else {
            let mut oarr = [0; 4];

            let aleft = &self.buff[lpos];
            let left = aleft.len() - offset;
            let right = std::mem::size_of::<u32>() - left;
            oarr[..left].copy_from_slice(read_init_slice(&aleft[offset..]));

            let aright = &self.buff[lpos + 1];
            oarr[left..].copy_from_slice(read_init_slice(&aright[..right]));

            u32::from_be_bytes(oarr)
        }
    }
    pub fn read_u8(&self, pos: usize) -> u8 {
        let lpos = pos / settings::MEMPOOL_CHUNK_SIZE_BYTE;
        let offset = pos % settings::MEMPOOL_CHUNK_SIZE_BYTE;

        let arr = &self.buff[lpos];
        // Safety: callers only read bytes previously written.
        unsafe { arr[offset].assume_init() }
    }
    pub fn read_data(&self, pos: usize, out: &mut [u8]) {
        let mut cpos = pos;
        let mut clen = 0;
        while clen < out.len() {
            let lpos = cpos / settings::MEMPOOL_CHUNK_SIZE_BYTE;
            let offset = cpos % settings::MEMPOOL_CHUNK_SIZE_BYTE;

            let arr = &self.buff[lpos]; // может не попасть в один
            let wlen = (out.len() - clen).min(settings::MEMPOOL_CHUNK_SIZE_BYTE - offset);
            out[clen..clen + wlen].copy_from_slice(read_init_slice(&arr[offset..offset + wlen]));

            cpos += settings::MEMPOOL_CHUNK_SIZE_BYTE - offset;
            clen += wlen;
        }
    }

    /// Appends `len` bytes from `pos` to `out`, chunk by chunk as they are stored. The caller
    /// holds the pool lock for the copy only, not for the work on the bytes.
    pub fn read_data_into(&self, pos: usize, len: usize, out: &mut Vec<u8>) {
        out.reserve(len);
        let mut cpos = pos;
        let mut clen = 0;
        while clen < len {
            let lpos = cpos / settings::MEMPOOL_CHUNK_SIZE_BYTE;
            let offset = cpos % settings::MEMPOOL_CHUNK_SIZE_BYTE;

            let arr = &self.buff[lpos]; // может не попасть в один
            let wlen = (len - clen).min(settings::MEMPOOL_CHUNK_SIZE_BYTE - offset);
            out.extend_from_slice(read_init_slice(&arr[offset..offset + wlen]));

            cpos += settings::MEMPOOL_CHUNK_SIZE_BYTE - offset;
            clen += wlen;
        }
    }
}

pub trait ToBeBytes {
    type ByteArray: AsRef<[u8]>;
    fn to_be_bytes(&self) -> Self::ByteArray;
}
impl ToBeBytes for u8 {
    type ByteArray = [u8; 1];
    fn to_be_bytes(&self) -> Self::ByteArray {
        u8::to_be_bytes(*self)
    }
}
impl ToBeBytes for i32 {
    type ByteArray = [u8; 4];
    fn to_be_bytes(&self) -> Self::ByteArray {
        i32::to_be_bytes(*self)
    }
}
impl ToBeBytes for u32 {
    type ByteArray = [u8; 4];
    fn to_be_bytes(&self) -> Self::ByteArray {
        u32::to_be_bytes(*self)
    }
}
impl ToBeBytes for u64 {
    type ByteArray = [u8; 8];
    fn to_be_bytes(&self) -> Self::ByteArray {
        u64::to_be_bytes(*self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn write_read_u32_across_chunk_boundary() {
        let mut mp = Mempool::new();
        let (pos, len) = mp.alloc(settings::MEMPOOL_CHUNK_SIZE_BYTE + 16);
        assert_eq!(len, settings::MEMPOOL_CHUNK_SIZE_BYTE + 16);

        let p = pos + settings::MEMPOOL_CHUNK_SIZE_BYTE - 2; // 2 bytes left in chunk
        let v: u32 = 0xA1B2_C3D4;
        mp.write_num(p, v);
        assert_eq!(mp.read_u32(p), v);
    }

    #[test]
    fn write_read_u64_across_chunk_boundary() {
        let mut mp = Mempool::new();
        let (pos, len) = mp.alloc(settings::MEMPOOL_CHUNK_SIZE_BYTE + 32);
        assert_eq!(len, settings::MEMPOOL_CHUNK_SIZE_BYTE + 32);

        let p = pos + settings::MEMPOOL_CHUNK_SIZE_BYTE - 3; // 3 bytes left in chunk
        let v: u64 = 0x0102_0304_0506_0708;
        mp.write_num(p, v);
        assert_eq!(mp.read_u64(p), v);
    }

    #[test]
    fn write_read_data_across_chunk_boundary() {
        let mut mp = Mempool::new();
        let data_len = 128;
        let (pos, _) = mp.alloc(settings::MEMPOOL_CHUNK_SIZE_BYTE + data_len);

        let start = pos + settings::MEMPOOL_CHUNK_SIZE_BYTE - 64;
        let data: Vec<u8> = (0..data_len as u8).collect();
        mp.write_data(start, &data);

        let mut out = vec![0u8; data_len];
        mp.read_data(start, &mut out);
        assert_eq!(out, data);
    }

    #[test]
    fn read_data_into_appends_after_what_is_there_and_across_chunk_boundary() {
        let mut mp = Mempool::new();
        let data_len = 2 * settings::MEMPOOL_CHUNK_SIZE_BYTE + 128;
        let (pos, _) = mp.alloc(data_len + settings::MEMPOOL_CHUNK_SIZE_BYTE);

        let start = pos + settings::MEMPOOL_CHUNK_SIZE_BYTE - 64;
        let data: Vec<u8> = (0..data_len).map(|i| (i % 251) as u8).collect();
        mp.write_data(start, &data);

        let mut out = b"head".to_vec();
        mp.read_data_into(start, data_len, &mut out);
        assert_eq!(&out[..4], b"head");
        assert_eq!(&out[4..], &data[..]);
    }

    #[test]
    fn alloc_reuses_freed_block() {
        let mut mp = Mempool::new();
        let (p1, l1) = mp.alloc(256);
        let (p2, l2) = mp.alloc(256);
        assert_eq!(l1, 256);
        assert_eq!(l2, 256);
        assert_ne!(p1, p2);

        mp.free(p1, l1);
        let (p3, l3) = mp.alloc(256);
        assert_eq!(l3, 256);
        assert_eq!(p3, p1);
    }

    #[test]
    fn alloc_split_removes_original_segment_size() {
        let mut mp = Mempool::new();

        // Allocate one larger block and free it, creating a single free segment of that size.
        let (p, l) = mp.alloc(512);
        mp.free(p, l);

        // Alloc a smaller block from it -> split.
        let (_p2, l2) = mp.alloc(128);
        assert_eq!(l2, 128);

        // It becomes one allocated 128 segment + one free 384 tail segment: the sizes
        // 512 and 128 have no free positions, so they have no buckets.
        assert!(!mp.free_mem.contains_key(&512));
        assert!(!mp.free_mem.contains_key(&128));
        assert_eq!(
            mp.free_mem.get(&384).map(Vec::as_slice),
            Some(&[p + 128][..])
        );
    }

    /// An exact fit takes the position and leaves the bucket empty, but only one empty
    /// bucket is kept: the next size to empty is dropped, and `free` brings a bucket back.
    #[test]
    fn alloc_exact_keeps_one_empty_size_bucket() {
        let mut mp = Mempool::new();
        let (p, l) = mp.alloc(256);
        let (q, m) = mp.alloc(512);
        mp.free(p, l);
        mp.free(q, m);

        assert_eq!(mp.alloc(l), (p, l));
        assert_eq!(mp.free_mem.get(&l).map(Vec::as_slice), Some(&[][..]));
        assert!(mp.has_empty_bucket);

        assert_eq!(mp.alloc(m), (q, m));
        assert!(!mp.free_mem.contains_key(&m));

        // Freed again: the bucket of 256 is refilled, the one of 512 is made again.
        mp.free(p, l);
        mp.free(q, m);
        assert!(!mp.has_empty_bucket);
        assert_eq!(mp.free_mem.get(&l).map(Vec::as_slice), Some(&[p][..]));
        assert_eq!(mp.free_mem.get(&m).map(Vec::as_slice), Some(&[q][..]));
        assert_eq!(mp.alloc(m), (q, m));
        assert_eq!(mp.alloc(l), (p, l));
    }

    /// Of the free blocks that fit, the one of the smallest size is taken.
    #[test]
    fn alloc_takes_the_smallest_free_block_that_fits() {
        let mut mp = Mempool::new();
        let big = mp.alloc(8192);
        let small = mp.alloc(4096);
        mp.free(big.0, big.1);
        mp.free(small.0, small.1);

        // 4096 fits better than 8192: the rest of it (1096 bytes) stays free.
        assert_eq!(mp.alloc(3000), (small.0, 3000));
        assert_eq!(mp.free_mem[&1096].as_slice(), [small.0 + 3000]);
        assert_eq!(mp.free_mem[&8192].as_slice(), [big.0]);
    }

    #[test]
    fn check_free_mem_shrinks_free_tail_when_large_enough() {
        let mut mp = Mempool::new();
        let chunk = settings::MEMPOOL_CHUNK_SIZE_BYTE;

        // Grow beyond resize threshold (in bytes).
        let total_mb = settings::MEMPOOL_OVER_SIZE_MB + 16;
        let total_bytes = total_mb * 1024 * 1024;
        let total_chunks = total_bytes.div_ceil(chunk);

        let mut positions = Vec::with_capacity(total_chunks);
        for _ in 0..total_chunks {
            let (p, l) = mp.alloc(chunk);
            assert_eq!(l, chunk);
            positions.push(p);
        }
        assert_eq!(mp.buff.len(), total_chunks);

        // Free a big tail: >= 50% to exceed MEMPOOL_MIN_PERCENT_FOR_RESIZE (0.25).
        let free_tail_chunks = total_chunks / 2;
        let tail_start_ix = total_chunks - free_tail_chunks;
        for &p in &positions[tail_start_ix..] {
            mp.free(p, chunk);
        }

        let before_chunks = mp.buff.len();
        let _ = mp.check_free_mem(0);
        let after_chunks = mp.buff.len();

        assert_eq!(before_chunks - after_chunks, free_tail_chunks);
    }

    #[test]
    fn shrink_free_tail_can_shrink_multiple_steps_in_one_call() {
        let mut mp = Mempool::new();
        let chunk = settings::MEMPOOL_CHUNK_SIZE_BYTE;

        // Build an artificial free list with two tail blocks that can be shrunk one after another.
        // This targets the iterative shrink loop itself (not the coalescing logic).
        mp.buff = (0..4).map(|_| Box::new_uninit_slice(chunk)).collect();
        mp.free_len = 2 * chunk;
        mp.free_count = 0;
        mp.free_mem = BTreeMap::from([(chunk, vec![2 * chunk, 3 * chunk])]);

        mp.shrink_free_tail_for_test();

        // We should shrink 2 chunks: from 4 -> 2.
        assert_eq!(mp.buff.len(), 2);
        assert_eq!(mp.free_len, 0);
        assert!(!mp.free_mem.contains_key(&chunk));
    }

    #[test]
    fn check_free_mem_does_not_shrink_unaligned_tail() {
        let mut mp = Mempool::new();
        let chunk = settings::MEMPOOL_CHUNK_SIZE_BYTE;

        // Grow beyond resize threshold.
        let total_mb = settings::MEMPOOL_OVER_SIZE_MB + 16;
        let total_bytes = total_mb * 1024 * 1024;
        let total_chunks = total_bytes.div_ceil(chunk);

        let mut positions = Vec::with_capacity(total_chunks);
        for _ in 0..total_chunks {
            let (p, l) = mp.alloc(chunk);
            assert_eq!(l, chunk);
            positions.push(p);
        }

        // Create a tail block that ends at buffer end but is NOT chunk-aligned:
        // free the last chunk (aligned), then allocate a small piece from it, leaving an unaligned free tail.
        let last = *positions.last().unwrap();
        mp.free(last, chunk);
        let (_p, _l) = mp.alloc(16); // takes from that free chunk, leaving endlen = chunk-16 at last+16

        let before_chunks = mp.buff.len();
        let _ = mp.check_free_mem(0);
        let after_chunks = mp.buff.len();

        // Should not shrink because tail free block is unaligned (pos % chunk != 0).
        assert_eq!(after_chunks, before_chunks);
    }

    #[test]
    fn check_free_mem_shrinks_but_keeps_reserved_req_at_tail_start() {
        let mut mp = Mempool::new();
        let chunk = settings::MEMPOOL_CHUNK_SIZE_BYTE;

        let total_mb = settings::MEMPOOL_OVER_SIZE_MB + 16;
        let total_bytes = total_mb * 1024 * 1024;
        let total_chunks = total_bytes.div_ceil(chunk);

        let mut positions = Vec::with_capacity(total_chunks);
        for _ in 0..total_chunks {
            let (p, l) = mp.alloc(chunk);
            assert_eq!(l, chunk);
            positions.push(p);
        }
        assert_eq!(mp.buff.len(), total_chunks);

        // Free a big tail; then request exactly one chunk. The allocator inside
        // check_free_mem(req_size) may pick the tail as req_pos; shrinking must not remove req.
        let free_tail_chunks = total_chunks / 2;
        let tail_start_ix = total_chunks - free_tail_chunks;
        let tail_start_pos = positions[tail_start_ix];
        for &p in &positions[tail_start_ix..] {
            mp.free(p, chunk);
        }

        let got = mp.check_free_mem(chunk);
        let after_chunks = mp.buff.len();

        // We should keep exactly one chunk (the reserved req) at the tail start.
        assert_eq!(after_chunks, tail_start_ix + 1);
        assert_eq!(got, Some((tail_start_pos, chunk)));
    }

    #[test]
    fn new_mem_updates_free_len_for_endlen() {
        let mut mp = Mempool::new();
        let chunk = settings::MEMPOOL_CHUNK_SIZE_BYTE;

        let req = chunk + 16;
        let (_p, l) = mp.alloc(req);
        assert_eq!(l, req);

        // new_mem() should have created exactly one free tail block of size (chunk - 16).
        assert_eq!(mp.free_len, chunk - 16);
    }

    #[test]
    fn check_free_mem_coalesces_adjacent_frees_and_satisfies_request() {
        let mut mp = Mempool::new();
        let chunk = settings::MEMPOOL_CHUNK_SIZE_BYTE;

        // Make csz large enough so the internal "worth compressing" guard passes.
        // Allocate N chunks contiguously.
        let total_chunks = 20;
        let mut pos = Vec::with_capacity(total_chunks);
        for _ in 0..total_chunks {
            let (p, l) = mp.alloc(chunk);
            assert_eq!(l, chunk);
            pos.push(p);
        }
        for i in 1..total_chunks {
            assert_eq!(pos[i], pos[i - 1] + chunk);
        }

        // Free a large contiguous tail; it should coalesce into one big block.
        // Need enough free_len so the internal guard passes: (free_len - req) >= 0.2 * csz.
        let ix = 10;
        for &p in &pos[ix..total_chunks] {
            mp.free(p, chunk);
        }

        // Request 1 chunk from that coalesced region.
        let got = mp.check_free_mem(chunk);
        assert_eq!(got, Some((pos[ix], chunk)));

        // Next allocation of 1 chunk should reuse the remainder at pos[ix] + chunk.
        let (p2, l2) = mp.alloc(chunk);
        assert_eq!(l2, chunk);
        assert_eq!(p2, pos[ix] + chunk);
    }

    #[test]
    fn check_free_mem_does_not_coalesce_when_not_adjacent() {
        let mut mp = Mempool::new();
        let chunk = settings::MEMPOOL_CHUNK_SIZE_BYTE;

        let total_chunks = 20;
        let mut pos = Vec::with_capacity(total_chunks);
        for _ in 0..total_chunks {
            let (p, l) = mp.alloc(chunk);
            assert_eq!(l, chunk);
            pos.push(p);
        }

        // Free many chunks, but only at even indices => none are adjacent.
        for i in (0..total_chunks).step_by(2) {
            mp.free(pos[i], chunk);
        }

        // No adjacency => no coalescing => check_free_mem should not find a merged block.
        // With a large request, alloc() can't satisfy it either, so we expect None.
        let got = mp.check_free_mem(2 * chunk);
        assert_eq!(got, None);
    }

    #[test]
    fn alloc_free_1mb_reuses_without_growth() {
        let mut mp = Mempool::new();
        let sz = 1024 * 1024 + 17;
        let (p0, l0) = mp.alloc(sz);
        assert_eq!(l0, sz);
        let chunks_after_first = mp.buff.len();
        mp.free(p0, l0);
        for i in 0..200 {
            let (p, l) = mp.alloc(sz);
            assert_eq!(l, sz, "iter {i}");
            mp.free(p, l);
        }
        assert_eq!(
            mp.buff.len(),
            chunks_after_first,
            "buff grew: free_len={} keys={:?}",
            mp.free_len,
            mp.free_mem.keys().copied().collect::<Vec<_>>()
        );
    }

    #[test]
    fn free_restores_missing_size_bucket() {
        let mut mp = Mempool::new();
        let (p, l) = mp.alloc(128);
        mp.free_mem.clear();
        mp.free_len = 0;
        mp.free(p, l);
        assert!(mp
            .free_mem
            .get(&l)
            .is_some_and(|positions| positions.contains(&p)));
        let (p2, l2) = mp.alloc(128);
        assert_eq!((p2, l2), (p, l));
    }

    #[test]
    fn coalesce_after_restored_bucket_does_not_panic() {
        let mut mp = Mempool::new();
        let (p1, l) = mp.alloc(128);
        let (p2, _) = mp.alloc(128);
        let _live = mp.alloc(128);
        assert_eq!(p2, p1 + l);
        // The bucket of this size is gone while its segments are still live.
        assert!(!mp.free_mem.contains_key(&l));
        mp.free(p1, l);
        mp.free(p2, l);
        assert_eq!(mp.free_mem[&l].as_slice(), [p1, p2]);
        mp.check_free_mem(0);
        // Glued into one block: no bucket of size `l` is left.
        assert!(!mp.free_mem.contains_key(&l));
        assert!(mp.free_mem.get(&(2 * l)).is_some_and(|e| e.contains(&p1)));
        assert_eq!(mp.alloc(2 * l), (p1, 2 * l));
    }

    /// Free memory, chunks and free blocks with their positions in order.
    /// Free blocks of one length: the free positions.
    type FreeBlocks = BTreeMap<usize, Vec<usize>>;

    fn snapshot(mp: &Mempool) -> (usize, usize, FreeBlocks) {
        let free_mem = mp
            .free_mem
            .iter()
            .map(|(len, positions)| {
                let mut positions = positions.clone();
                positions.sort_unstable();
                (*len, positions)
            })
            .collect();
        (mp.free_len, mp.buff.len(), free_mem)
    }

    /// Of the glued blocks long enough for the request, the shortest one is taken — not the
    /// first one by address and not the last one.
    #[test]
    fn defragmentation_takes_the_shortest_glued_block_that_fits() {
        let build = || {
            let mut mp = Mempool::new();
            let mut runs = Vec::new();
            // Everything is cut from one chunk in turn: an allocation takes the start of the
            // free tail of the chunk and leaves the rest of it. The pairs are freed only once
            // the chunk is full: with more free memory an allocation would defragment itself.
            // The shortest pair is in the middle of the chunk, so taking the first or the last
            // glued block that fits gives another block.
            for &piece in &[48usize, 16, 32] {
                // Allocated for good: it keeps the runs apart.
                let _separator = mp.alloc(8 * 1024);
                let first = mp.alloc(piece * 1024);
                let second = mp.alloc(piece * 1024);
                assert_eq!(
                    (first.1, second.0),
                    (piece * 1024, first.0 + first.1),
                    "the two pieces are not neighbours"
                );
                runs.push((first, second));
            }
            // Takes the rest of the chunk: once the pairs are freed, they are all that is free.
            let _filler = mp.alloc(40 * 1024);
            let runs = runs
                .into_iter()
                .map(|(first, second)| {
                    mp.free(first.0, first.1);
                    mp.free(second.0, second.1);
                    (first.0, 2 * first.1)
                })
                .collect::<Vec<_>>();
            (mp, runs)
        };
        let (mut current, runs) = build();
        let (mut reference, _) = build();
        let req = 20 * 1024;
        assert_eq!(current.check_free_mem(req), Some((runs[1].0, req)));
        assert_eq!(
            reference.check_free_mem_reference(req),
            Some((runs[1].0, req))
        );
    }

    /// The pool's defragmentation and the reference one give the same blocks, on one sequence
    /// of allocations and frees of several sizes freed in a random order. Before every
    /// defragmentation the pool is copied for the reference one: the two leave the positions in
    /// their lists in a different order, so one pool cannot follow both.
    #[test]
    fn defragmentation_gives_what_the_reference_one_does() {
        let mut seed: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut next = move || {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (seed >> 33) as usize
        };
        let sizes = [1024, 4096, 65536, 3000, 700, 2048];
        let mut current = Mempool::new();
        let mut live: Vec<(usize, usize)> = Vec::new();
        for step in 0..6000 {
            match next() % 100 {
                r if live.is_empty() || r < 55 => {
                    let size = sizes[next() % sizes.len()];
                    live.push(current.alloc(size));
                }
                r if r < 90 => {
                    let i = next() % live.len();
                    let (pos, len) = live.swap_remove(i);
                    current.free(pos, len);
                }
                _ => {
                    let req = [0, 0, 5000, 100_000][next() % 4];
                    let mut reference = Mempool {
                        buff: current.buff.clone(),
                        free_mem: current.free_mem.clone(),
                        free_len: current.free_len,
                        free_count: current.free_count,
                        has_empty_bucket: current.has_empty_bucket,
                        free_pos_scratch: Vec::new(),
                        glued_scratch: Vec::new(),
                    };
                    let got = current.check_free_mem(req);
                    let expected = reference.check_free_mem_reference(req);
                    assert_eq!(got, expected, "step {step}, request {req}");
                    assert_eq!(
                        snapshot(&current),
                        snapshot(&reference),
                        "step {step}, request {req}"
                    );
                    for pool in [&current, &reference] {
                        let empty = pool
                            .free_mem
                            .values()
                            .filter(|positions| positions.is_empty())
                            .count();
                        assert!(
                            empty <= 1 && pool.has_empty_bucket == (empty == 1),
                            "{empty} empty size buckets, step {step}, request {req}"
                        );
                    }
                    current.free_count = 0;
                    // The reserved block is allocated from now on, until freed like the others.
                    if let Some(block) = got {
                        current.free_len -= block.1;
                        live.push(block);
                    }
                }
            }
        }
    }

    /// A pool of `blocks` blocks of `block_size` bytes: in every group of `group` consecutive
    /// blocks the first `free_of` are freed, so free blocks lie in runs of `free_of`. Returns
    /// the milliseconds of one `defrag`, best of `runs`.
    fn defrag_ms(
        block_size: usize,
        blocks: usize,
        group: usize,
        free_of: usize,
        runs: u32,
        defrag: fn(&mut Mempool, usize) -> Option<(usize, usize)>,
    ) -> f64 {
        let mut best = f64::MAX;
        for _ in 0..runs {
            let mut mp = Mempool::new();
            let placed: Vec<(usize, usize)> = (0..blocks).map(|_| mp.alloc(block_size)).collect();
            let mut freed = 0;
            for (i, &(pos, len)) in placed.iter().enumerate() {
                if i % group < free_of {
                    mp.free(pos, len);
                    freed += 1;
                }
            }
            // Tails of the last chunk in each run of allocations are free as well.
            let before = mp.debug_free_len();
            assert!(before >= freed * block_size);
            let started = std::time::Instant::now();
            let _ = defrag(&mut mp, 0);
            let ms = started.elapsed().as_secs_f64() * 1e3;
            mp.free_count = 0;
            assert_eq!(
                mp.debug_free_len(),
                before,
                "free memory changed by a defragmentation"
            );
            best = best.min(ms);
        }
        best
    }

    #[test]
    fn new_mem_exact_multiple_allocates_no_extra_chunk() {
        let chunk = settings::MEMPOOL_CHUNK_SIZE_BYTE;
        let mut mp = Mempool::new();

        assert_eq!(mp.alloc(0), (0, 0));
        assert_eq!(mp.buff.len(), 0);
        assert_eq!(mp.free_len, 0);

        assert_eq!(mp.alloc(chunk), (0, chunk));
        assert_eq!(mp.buff.len(), 1);
        assert_eq!(mp.free_len, 0);

        assert_eq!(mp.alloc(2 * chunk), (chunk, 2 * chunk));
        assert_eq!(mp.buff.len(), 3);
        assert_eq!(mp.free_len, 0);
    }

    /// Measures only, so it is not in the default set. A debug build takes minutes: run with
    /// `CARGO_PROFILE_TEST_OPT_LEVEL=3 cargo test --lib -- --ignored --nocapture defragmentation_takes`.
    #[test]
    #[ignore]
    fn check_free_mem_how_long_one_defragmentation_takes() {
        for &blocks in &[10_000usize, 20_000, 40_000] {
            for &(group, free_of, name) in &[
                (2usize, 1usize, "nothing to glue"),
                (4, 2, "pairs"),
                (1, 1, "whole pool"),
            ] {
                let current = defrag_ms(1024, blocks, group, free_of, 3, Mempool::check_free_mem);
                let reference = defrag_ms(
                    1024,
                    blocks,
                    group,
                    free_of,
                    3,
                    Mempool::check_free_mem_reference,
                );
                println!(
                    "{blocks} blocks of 1 KiB ({} MiB), {name}: current {current:.3} ms, reference {reference:.3} ms",
                    blocks / 1024
                );
            }
        }
    }

    #[test]
    fn alloc_split_emptied_bucket_reuses_vec_and_clears_empty_flag() {
        let mut mp = Mempool::new();
        let (p0, _) = mp.alloc(100);
        assert_eq!(p0, 0);
        let size0 = settings::MEMPOOL_CHUNK_SIZE_BYTE - 100;
        let bucket_ptr = mp.free_mem.get(&size0).expect("tail bucket").as_ptr();

        // Splitting the sole block at `size0` reuses its Vec for the `Vacant` tail bucket.
        let (_p1, _) = mp.alloc(200);
        let size1 = size0 - 200;
        assert!(!mp.free_mem.contains_key(&size0));
        let reused = mp.free_mem.get(&size1).expect("reused tail bucket");
        assert_eq!(reused.as_ptr(), bucket_ptr);
        assert_eq!(reused.len(), 1);

        // `Occupied` empty bucket created by exact fit is cleared when a split lands on it.
        let mut mp2 = Mempool::new();
        let (x0, _) = mp2.alloc(300);
        let (_sep0, _) = mp2.alloc(16);
        let (x1, _) = mp2.alloc(350);
        let (_sep1, _) = mp2.alloc(16);
        mp2.free(x0, 300);
        let (_x0_re, _) = mp2.alloc(300); // leaves empty bucket at 300
        assert!(mp2.has_empty_bucket);
        assert!(mp2.free_mem.get(&300).is_some_and(Vec::is_empty));
        mp2.free(x1, 350);
        let (_slice, _) = mp2.alloc(50); // splits 350 -> 50 + 300 into empty 300 bucket
        assert!(!mp2.has_empty_bucket);
        assert_eq!(mp2.free_mem.get(&300).unwrap().len(), 1);
    }
}
