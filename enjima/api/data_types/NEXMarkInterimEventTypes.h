//
// Created by mjasoria on 2026-11-12.
//

#ifndef ENJIMA_NEXMARK_INTERIM_EVENT_TYPES_H
#define ENJIMA_NEXMARK_INTERIM_EVENT_TYPES_H

#include "spdlog/spdlog.h"
#include <cstdint>
#include <type_traits>

namespace enjima::api::data_types {

    /**
     * Query 1 Output: Currency conversion (price converted from USD to EUR).
     * Used when MapOperator converts uint64_t price (cents) -> double price (EUR).
     */
    class NEXMarkQ1ConvertedBidEvent {
    public:
        NEXMarkQ1ConvertedBidEvent() : auctionId_(0), bidderId_(0), price_(0.0), timestamp_(0) {}

        NEXMarkQ1ConvertedBidEvent(const std::uint32_t auctionId, const std::uint32_t bidderId, const double price,
                const std::uint64_t timestamp)
            : auctionId_(auctionId), bidderId_(bidderId), price_(price), timestamp_(timestamp)
        {
        }

        [[nodiscard]] std::uint32_t GetAuctionId() const
        {
            return auctionId_;
        }

        [[nodiscard]] std::uint32_t GetBidderId() const
        {
            return bidderId_;
        }

        [[nodiscard]] double GetPrice() const
        {
            return price_;
        }

        [[nodiscard]] std::uint64_t GetTimestamp() const
        {
            return timestamp_;
        }

    private:
        std::uint32_t auctionId_;
        std::uint32_t bidderId_;
        double price_;
        std::uint64_t timestamp_;
    };
    static_assert(std::is_trivially_copyable_v<NEXMarkQ1ConvertedBidEvent>);


    /**
     * Query 2 Output (Projecting after the FilterOperator):
     * Canonical NEXMark Q2 selects only (auctionId, price) for bids where auctionId % 123 == 0.
     * (Note: If Q2 only runs FilterOperator without projection, NEXMarkBidEvent can be used directly.)
     */
    class NEXMarkQ2ProjectedBidEvent {
    public:
        NEXMarkQ2ProjectedBidEvent() : auctionId_(0), price_(0), timestamp_(0) {}

        NEXMarkQ2ProjectedBidEvent(const std::uint32_t auctionId, const std::uint64_t price,
                const std::uint64_t timestamp)
            : auctionId_(auctionId), price_(price), timestamp_(timestamp)
        {
        }

        [[nodiscard]] std::uint32_t GetAuctionId() const
        {
            return auctionId_;
        }

        [[nodiscard]] std::uint64_t GetPrice() const
        {
            return price_;
        }

        [[nodiscard]] std::uint64_t GetTimestamp() const
        {
            return timestamp_;
        }

    private:
        std::uint32_t auctionId_;
        std::uint64_t price_;
        std::uint64_t timestamp_;
    };
    static_assert(std::is_trivially_copyable_v<NEXMarkQ2ProjectedBidEvent>);


    /**
     * Query 5 Optional Pre-Window Projection:
     * Projects NEXMarkBidEvent down to (auctionId, timestamp) before the sliding window,
     * similar to YSBProjectedEvent in YSBInterimEventTypes.h.
     */
    class NEXMarkProjectedBidEvent {
    public:
        NEXMarkProjectedBidEvent() : auctionId_(0), timestamp_(0) {}

        NEXMarkProjectedBidEvent(const std::uint32_t auctionId, const std::uint64_t timestamp)
            : auctionId_(auctionId), timestamp_(timestamp)
        {
        }

        [[nodiscard]] std::uint32_t GetAuctionId() const
        {
            return auctionId_;
        }

        [[nodiscard]] std::uint64_t GetTimestamp() const
        {
            return timestamp_;
        }

    private:
        std::uint32_t auctionId_;
        std::uint64_t timestamp_;
    };
    static_assert(std::is_trivially_copyable_v<NEXMarkProjectedBidEvent>);


    /**
     * Query 5 Sliding Window Output:
     * Represents per-auction bid count in a sliding window: (auctionId, count, timestamp).
     * Used as intermediate output of the first SlidingEventTimeWindowOperator in a 2-stage Q5 pipeline.
     */
    class NEXMarkQ5WinEmitEvent {
    public:
        NEXMarkQ5WinEmitEvent() : auctionId_(0), count_(0), timestamp_(0) {}

        NEXMarkQ5WinEmitEvent(const std::uint32_t auctionId, const std::uint64_t count, const std::uint64_t timestamp)
            : auctionId_(auctionId), count_(count), timestamp_(timestamp)
        {
        }

        [[nodiscard]] std::uint32_t GetAuctionId() const
        {
            return auctionId_;
        }

        [[nodiscard]] std::uint64_t GetCount() const
        {
            return count_;
        }

        [[nodiscard]] std::uint64_t GetTimestamp() const
        {
            return timestamp_;
        }

    private:
        std::uint32_t auctionId_;
        std::uint64_t count_;
        std::uint64_t timestamp_;
    };
    static_assert(std::is_trivially_copyable_v<NEXMarkQ5WinEmitEvent>);


    /**
     * Query 5 Max Count Window Output (for 2-stage Q5 pipeline):
     * Represents the maximum bid count across all auctions in the current window slide.
     */
    class NEXMarkQ5MaxCountEmitEvent {
    public:
        NEXMarkQ5MaxCountEmitEvent() : maxCount_(0), timestamp_(0) {}

        NEXMarkQ5MaxCountEmitEvent(const std::uint64_t maxCount, const std::uint64_t timestamp)
            : maxCount_(maxCount), timestamp_(timestamp)
        {
        }

        [[nodiscard]] std::uint64_t GetMaxCount() const
        {
            return maxCount_;
        }

        [[nodiscard]] std::uint64_t GetTimestamp() const
        {
            return timestamp_;
        }

    private:
        std::uint64_t maxCount_;
        std::uint64_t timestamp_;
    };
    static_assert(std::is_trivially_copyable_v<NEXMarkQ5MaxCountEmitEvent>);


    /**
     * Query 5 Final Joined Output (for NebulaStream-style 2-stage Q5 pipeline):
     * Emitted after joining NEXMarkQ5WinEmitEvent with NEXMarkQ5MaxCountEmitEvent on count == maxCount.
     */
    class NEXMarkQ5JoinEmitEvent {
    public:
        NEXMarkQ5JoinEmitEvent() : auctionId_(0), count_(0), maxCount_(0), timestamp_(0) {}

        NEXMarkQ5JoinEmitEvent(const std::uint32_t auctionId, const std::uint64_t count, const std::uint64_t maxCount,
                const std::uint64_t timestamp)
            : auctionId_(auctionId), count_(count), maxCount_(maxCount), timestamp_(timestamp)
        {
        }

        [[nodiscard]] std::uint32_t GetAuctionId() const
        {
            return auctionId_;
        }

        [[nodiscard]] std::uint64_t GetCount() const
        {
            return count_;
        }

        [[nodiscard]] std::uint64_t GetMaxCount() const
        {
            return maxCount_;
        }

        [[nodiscard]] std::uint64_t GetTimestamp() const
        {
            return timestamp_;
        }

    private:
        std::uint32_t auctionId_;
        std::uint64_t count_;
        std::uint64_t maxCount_;
        std::uint64_t timestamp_;
    };
    static_assert(std::is_trivially_copyable_v<NEXMarkQ5JoinEmitEvent>);

    /**
     * Q8 (NebulaStream variant) Join Output
     * Represents the joined Bid and Auction record over a tumbling window.
     */
    class NEXMarkQ8NSJoinEmitEvent {
    public:
        NEXMarkQ8NSJoinEmitEvent()
            : auctionId_(0), bidderId_(0), price_(0), bidTimestamp_(0), sellerId_(0), initialBid_(0), reserve_(0),
              expires_(0), category_(0), auctionTimestamp_(0), timestamp_(0)
        {
        }

        NEXMarkQ8NSJoinEmitEvent(const uint32_t auctionId, const uint32_t bidderId, const uint64_t price,
                const uint64_t bidTimestamp, const uint32_t sellerId, const uint32_t initialBid, const uint32_t reserve,
                const uint64_t expires, const uint32_t category, const uint64_t auctionTimestamp,
                const uint64_t timestamp)
            : auctionId_(auctionId), bidderId_(bidderId), price_(price), bidTimestamp_(bidTimestamp),
              sellerId_(sellerId), initialBid_(initialBid), reserve_(reserve), expires_(expires), category_(category),
              auctionTimestamp_(auctionTimestamp), timestamp_(timestamp)
        {
        }

        [[nodiscard]] uint32_t GetAuctionId() const
        {
            return auctionId_;
        }

        [[nodiscard]] uint32_t GetBidderId() const
        {
            return bidderId_;
        }

        [[nodiscard]] uint64_t GetPrice() const
        {
            return price_;
        }

        [[nodiscard]] uint64_t GetBidTimestamp() const
        {
            return bidTimestamp_;
        }

        [[nodiscard]] uint32_t GetSellerId() const
        {
            return sellerId_;
        }

        [[nodiscard]] uint32_t GetInitialBid() const
        {
            return initialBid_;
        }

        [[nodiscard]] uint32_t GetReserve() const
        {
            return reserve_;
        }

        [[nodiscard]] uint64_t GetExpires() const
        {
            return expires_;
        }

        [[nodiscard]] uint32_t GetCategory() const
        {
            return category_;
        }

        [[nodiscard]] uint64_t GetAuctionTimestamp() const
        {
            return auctionTimestamp_;
        }

        [[nodiscard]] uint64_t GetTimestamp() const
        {
            return timestamp_;
        }

    private:
        uint32_t auctionId_;
        uint32_t bidderId_;
        uint64_t price_;
        uint64_t bidTimestamp_;
        uint32_t sellerId_;
        uint32_t initialBid_;
        uint32_t reserve_;
        uint64_t expires_;
        uint32_t category_;
        uint64_t auctionTimestamp_;
        uint64_t timestamp_;
    };
    static_assert(std::is_trivially_copyable_v<NEXMarkQ8NSJoinEmitEvent>);

    /**
     * Q8 Join Output:
     * Represents a joined Person and Auction record (P.id == A.sellerId) over a tumbling window
     */
    class NEXMarkQ8JoinEmitEvent {
    public:
        NEXMarkQ8JoinEmitEvent() : personId_(0), name_{}, startTimestamp_(0), endTimestamp_(0) {}

        NEXMarkQ8JoinEmitEvent(const uint32_t personId, const std::string_view name, const uint64_t startTimestamp,
                const uint64_t endTimestamp)
            : personId_(personId), name_{}, startTimestamp_(startTimestamp), endTimestamp_(endTimestamp)
        {
            if (!name.empty()) {
                std::memcpy(name_.data(), name.data(), std::min(name.size(), name_.size() - 1));
            }
        }

        [[nodiscard]] uint32_t GetPersonId() const
        {
            return personId_;
        }

        [[nodiscard]] std::string_view GetName() const
        {
            return std::string_view{name_.data(), strnlen(name_.data(), name_.size())};
        }

        [[nodiscard]] uint64_t GetStartTimestamp() const
        {
            return startTimestamp_;
        }

        [[nodiscard]] uint64_t GetEndTimestamp() const
        {
            return endTimestamp_;
        }

    private:
        std::uint32_t personId_;
        std::array<char, 32> name_;
        std::uint64_t startTimestamp_;
        std::uint64_t endTimestamp_;
    };
    static_assert(std::is_trivially_copyable_v<NEXMarkQ8JoinEmitEvent>);
}// namespace enjima::api::data_types

template<>
struct fmt::formatter<enjima::api::data_types::NEXMarkQ1ConvertedBidEvent> : formatter<string_view> {
    template<typename FormatContext>
    auto format(const enjima::api::data_types::NEXMarkQ1ConvertedBidEvent& event, FormatContext& ctx) const
    {
        return fmt::format_to(ctx.out(),
                "NEXMarkQ1ConvertedBidEvent(auctionId={}, bidderId={}, price={}, timestamp={})", event.GetAuctionId(),
                event.GetBidderId(), event.GetPrice(), event.GetTimestamp());
    }
};

template<>
struct fmt::formatter<enjima::api::data_types::NEXMarkQ2ProjectedBidEvent> : formatter<string_view> {
    template<typename FormatContext>
    auto format(const enjima::api::data_types::NEXMarkQ2ProjectedBidEvent& event, FormatContext& ctx) const
    {
        return fmt::format_to(ctx.out(), "NEXMarkQ2ProjectedBidEvent(auctionId={}, price={}, timestamp={})",
                event.GetAuctionId(), event.GetPrice(), event.GetTimestamp());
    }
};

template<>
struct fmt::formatter<enjima::api::data_types::NEXMarkProjectedBidEvent> : formatter<string_view> {
    template<typename FormatContext>
    auto format(const enjima::api::data_types::NEXMarkProjectedBidEvent& event, FormatContext& ctx) const
    {
        return fmt::format_to(ctx.out(), "NEXMarkProjectedBidEvent(auctionId={}, timestamp={})", event.GetAuctionId(),
                event.GetTimestamp());
    }
};

template<>
struct fmt::formatter<enjima::api::data_types::NEXMarkQ5WinEmitEvent> : formatter<string_view> {
    template<typename FormatContext>
    auto format(const enjima::api::data_types::NEXMarkQ5WinEmitEvent& event, FormatContext& ctx) const
    {
        return fmt::format_to(ctx.out(), "NEXMarkQ5WinEmitEvent(auctionId={}, count={}, timestamp={})",
                event.GetAuctionId(), event.GetCount(), event.GetTimestamp());
    }
};

template<>
struct fmt::formatter<enjima::api::data_types::NEXMarkQ5MaxCountEmitEvent> : formatter<string_view> {
    template<typename FormatContext>
    auto format(const enjima::api::data_types::NEXMarkQ5MaxCountEmitEvent& event, FormatContext& ctx) const
    {
        return fmt::format_to(ctx.out(), "NEXMarkQ5MaxCountEmitEvent(maxCount={}, timestamp={})", event.GetMaxCount(),
                event.GetTimestamp());
    }
};

template<>
struct fmt::formatter<enjima::api::data_types::NEXMarkQ5JoinEmitEvent> : formatter<string_view> {
    template<typename FormatContext>
    auto format(const enjima::api::data_types::NEXMarkQ5JoinEmitEvent& event, FormatContext& ctx) const
    {
        return fmt::format_to(ctx.out(), "NEXMarkQ5JoinEmitEvent(auctionId={}, count={}, maxCount={}, timestamp={})",
                event.GetAuctionId(), event.GetCount(), event.GetMaxCount(), event.GetTimestamp());
    }
};

template<>
struct fmt::formatter<enjima::api::data_types::NEXMarkQ8NSJoinEmitEvent> : formatter<string_view> {
    template<typename FormatContext>
    auto format(const enjima::api::data_types::NEXMarkQ8NSJoinEmitEvent& event, FormatContext& ctx) const
    {
        return fmt::format_to(ctx.out(),
                "NEXMarkQ8JoinEmitEvent(auctionId={}, bidderId={}, price={}, bidTimestamp={}, sellerId={}, "
                "initialBid={}, "
                "reserve={}, expires={}, category={}, auctionTimestamp={}, timestamp={})",
                event.GetAuctionId(), event.GetBidderId(), event.GetPrice(), event.GetBidTimestamp(),
                event.GetSellerId(), event.GetInitialBid(), event.GetReserve(), event.GetExpires(), event.GetCategory(),
                event.GetAuctionTimestamp(), event.GetTimestamp());
    }
};

template<>
struct fmt::formatter<enjima::api::data_types::NEXMarkQ8JoinEmitEvent> : formatter<string_view> {
    template<typename FormatContext>
    auto format(const enjima::api::data_types::NEXMarkQ8JoinEmitEvent& event, FormatContext& ctx) const
    {
        return fmt::format_to(ctx.out(), "NEXMarkQ8JoinEmitEvent(personId={}, name={}, start={}, end={})",
                event.GetPersonId(), event.GetName(), event.GetStartTimestamp(), event.GetEndTimestamp());
    }
};

#endif//ENJIMA_NEXMARK_INTERIM_EVENT_TYPES_H