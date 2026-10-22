use std::{collections::HashSet, net::Ipv4Addr};

/*
 * This serves as a Distributed Hash Table
 * and an address book of sorts for the nodes 
 * that were directly connected by this node 
 * at some point
 */
pub struct AddrBook
{
    pub addr_set: HashSet<Ipv4Addr>,
}

impl AddrBook
{
    pub fn add_addr(&self, ) // can be used manually to start a new node
    {
        
    }
}

pub fn generate_addr_book()
{
    // Try loading from disk first
    // if fails then create it
}