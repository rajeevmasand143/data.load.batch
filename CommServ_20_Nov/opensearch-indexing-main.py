from CommonService.indexing.os_indexing import OpenSearchIndexManager
from CommonService.indexing.mapping import mapper_os
import asyncio


# ============================================================================
# EXAMPLE USAGE
# ============================================================================
if __name__ == "__main__":
    print("="*80)
    print("OpenSearch Index Manager - AWS Profile Authentication")
    print("="*80 + "\n")
    
    # ========== STEP 1: Define Field Configuration ==========
    # field_configuration = {
    #     "text_fields": [
    #         "name",
    #         "title_t_en",
    #         "content_t",
    #         "shortdescription_t",
    #     ],
    #     "bool_fields": ["latestversion", "is_active"],
    #     "text_key_fields": ["article_authorsnames_s", "article_topicnames_t"],
    #     "date_fields": [
    #         "__smallcreateddate_tdt",
    #         "__smallupdateddate_tdt",
    #         "indextimestamp",
    #     ],
    #     "keyword_fields": [
    #         "uniqueid",
    #         "_fullpath",
    #         "page_category_s",
    #         "category",
    #     ],
    #     "vector_fields": [
    #         "content_t_vector",
    #         "title_t_en_vector",
    #     ],
    #     "int_fields": ["rating"],
    #     "vector_config": {
    #         "dimension": 1536,
    #         "method_name": "hnsw",
    #         "space_type": "innerproduct",
    #         "engine": "faiss"
    #     }
    # }
    
    field_configuration = {
    "text_fields": [
        "Data",
        "Description",
        "ReasonIdentified",
        "Title"
    ],
    "date_fields": [
        "DateTime"
    ],
    "keyword_fields": [
        "URL",
        "Concerns",
        "EmergingRiskName",
        "Region",
        "MiscTopics",
        "NAICSCODE",
        "NAICSDescription",
        "Source",
        "Tag"
    ],
    "object_fields": {
        "source_meta": ["rss_entry", "title"]
    },
    "vector_fields": [
        "Data",
        "Description",
        "ReasonIdentified",
        "Title"
    ],
    "vector_config": {
        "dimension": 1024,
        "method_name": "hnsw",
        "space_type": "innerproduct"
        # "engine": "faiss"
    }
    }

    # ========== STEP 2: Generate Mapping ==========
    print("Generating mapping...")
    mapping = mapper_os(field_configuration)
    print(mapping)
    print("✓ Mapping generated\n")
    
    # ========== STEP 3: Initialize OpenSearch Manager with Profile ==========
    # Option 1: Use default settings from OpenSearchSettings
    # os_manager = OpenSearchIndexManager(profile_name="Comm-Prop-Sandbox") 
    os_manager = OpenSearchIndexManager()
    
    # Option 2: Provide custom settings
    # custom_settings = OpenSearchSettings(
    #     os_endpoint="your-endpoint.us-east-1.aoss.amazonaws.com",
    #     profile_name="your-profile-name",
    #     os_region="us-east-1",
    #     service="aoss"
    # )
    # os_manager = OpenSearchIndexManager(settings=custom_settings)
    
    # Option 3: Just override profile name
    # os_manager = OpenSearchIndexManager(profile_name="MyCustomProfile")
    
    print()
    
    # ========== STEP 4: Create Index ==========
    index_name = "ei_articles_index"
    print(f"Creating index '{index_name}'...")
    create_response = asyncio.run(os_manager.create_index(index_name, mapping))
    print()
    
    # ========== STEP 5: Insert Single Document ==========
    sample_document = {
        "URL": "https://techxplore.com/news/2025-10-startup-sunlight-demand-dark.html",
        "DateTime": "2025-10-13T14:09:48.853392",
        "Concerns": ["property damage", "lawsuits", "liability", "new technology", "new research"],
        "Data": "A US startup plans to deliver 'sunlight on demand' after dark. Can it work? Would we want it to? Topics Week's top Latest news Unread news Subscribe Science X Account Sign In Sign in with Forget Password? Not a member? Sign up Learn more Automotive Business Computer Sciences Consumer & Gadgets Electronics & Semiconductors Energy & Green Tech Engineering Hardware Hi Tech & Innovation Internet Machine learning & AI Other Robotics Security Software Telecom Discover more light Light Sciences lights Science Electronics electronics share this! 29 Tweet Share Email Home Energy & Green Tech October 11, 2025 The GIST A US startup plans to deliver 'sunlight on demand' after dark.Can it work? Would we want it to? by Michael J. I. Brown, Matthew Kenworthy, The Conversation edited by Gaby Clark , reviewed by Andrew Zinin Editors\\' notes This article has been reviewed according to Science X\\'s editorial process and policies . Editors have highlighted the following attributes while ensuring the content\\'s credibility: fact-checked trusted source written by researcher(s) proofread Credit: Unsplash/CC0 Public Domain A proposed constellation of satellites has astronomers very worried. Unlike satellites that reflect sunlight and produce light pollution as an unfortunate byproduct, the ones by US startup Reflect Orbital would produce light pollution by design. The company promises to produce \"sunlight on demand\" with mirrors that beam sunlight down to Earth so solar farms can operate after sunset . It plans to start with an 18-meter test satellite named Earendil-1 which the company has applied to launch in 2026 . It would eventually be followed by about 4,000 satellites in orbit by 2030, according to the latest reports . So how bad would the light pollution be? And perhaps more importantly, can Reflect Orbital\\'s satellites even work as advertised? Bouncing sunlight In the same way you can bounce sunlight off a watch face to produce a spot of light, Reflect Orbital\\'s satellites would use mirrors to beam light onto a patch of Earth. But the scale involved is vastly different. Reflect Orbital\\'s satellites would orbit about 625km above the ground, and would eventually have mirrors 54 meters across . When you bounce light off your watch onto a nearby wall, the spot of light can be very bright. But if you bounce it onto a distant wall, the spot becomes larger—and dimmer. This is because the sun is not a point of light, but spans half a degree in angle in the sky. This means that at large distances, a beam of sunlight reflected off a flat mirror spreads out with an angle of half a degree. What does that mean in practice? Let\\'s take a satellite reflecting sunlight over a distance of roughly 800km—because a 625km-high satellite won\\'t always be directly overhead, but beaming the sunlight at an angle. The illuminated patch of ground would be at least 7km across. Even a curved mirror or a lens can\\'t focus the sunlight into a tighter spot due to the distance and the half-degree angle of the sun in the sky. Would this reflected sunlight be bright or dim? Well, for a single 54 meter satellite it will be 15,000 times fainter than the midday sun, but this is still far brighter than the full moon. Discover more Light light Sciences Science lights electronics Electronics The balloon test Last year, Reflect Orbital\\'s founder Ben Nowack posted a short video which summarized a test with the \"last thing to build before moving into space\". It was a reflector carried on a hot air balloon. In the test, a flat, square mirror roughly 2.5 meters across directs a beam of light down to solar panels and sensors. In one instance the team measures 516 watts of light per square meter while the balloon is at a distance of 242 meters. For comparison, the midday sun produces roughly 1,000 watts per square meter. So 516 watts per square meter is about half of that, which is enough to be useful. However, let\\'s scale the balloon test to space. As we noted earlier, if the satellites were 800km from the area of interest, the reflector would need to be 6.5km by 6.5km—42 square kilometers. It\\'s not practical to build such a giant reflector, so the balloon test has some limitations. So what is Reflect Orbital planning to do? Reflect Orbital\\'s plan is \"simple satellites in the right constellation shining on existing solar farms\". And their goal is only 200 watts per square meter —20% of the midday sun. Can smaller satellites deliver? If a single 54 meter satellite is 15,000 times fainter than the midday sun, you would need 3,000 of them to achieve 20% of the midday sun. That\\'s a lot of satellites to illuminate one region. Another issue: satellites at a 625km altitude move at 7.5 kilometers per second. So a satellite will be within 1,000km of a given location for no more than 3.5 minutes. This means 3,000 satellites would give you a few minutes of illumination. To provide even an hour, you\\'d need thousands more. Reflect Orbital isn\\'t lacking ambition. In one interview, Nowack suggested 250,000 satellites in 600km high orbits. That\\'s more than all the currently catalogued satellites and large pieces of space junk put together. And yet, that vast constellation would deliver only 20% of the midday sun to no more than 80 locations at once, based on our calculations above. In practice, even fewer locations would be illuminated due to cloudy weather. Additionally, given their altitude, the satellites could only deliver illumination to most locations near dusk and dawn, when the mirrors in low Earth orbit would be bathed in sunlight. Aware of this, Reflect Orbital plan for their constellation to encircle Earth above the day-night line in sun-synchronous orbits to keep them continuously in sunlight. Bright lights So, are mirrored satellites a practical means to produce affordable solar power at night? Probably not. Could they produce devastating light pollution ? Absolutely. In the early evening it doesn\\'t take long to spot satellites and space junk—and they\\'re not deliberately designed to be bright. With Reflect Orbital\\'s plan , even if just the test satellite works as planned, it will sometimes appear far brighter than the full moon. A constellation of such mirrors would be devastating to astronomy and dangerous to astronomers. To anyone looking through a telescope the surface of each mirror could be almost as bright as the surface of the sun, risking permanent eye damage . The light pollution will hinder everyone\\'s ability to see the cosmos and light pollution is known to impact the daily rhythms of animals as well. Although Reflect Orbital aims to illuminate specific locations, the satellites\\' beams would also sweep across Earth when moving from one location to the next. The night sky could be lit up with flashes of light brighter than the moon. The company did not reply to The Conversation about these concerns within deadline. However, it told Bloomberg this week it plans to redirect sunlight in ways that are \"brief, predictable and targeted\", avoiding observatories and sharing the locations of the satellites so scientists can plan their work. The consequences would be dire It remains to be seen whether Reflect Orbital\\'s project will get off the ground. The company may launch a test satellite, but it\\'s a long way from that to getting 250,000 enormous mirrors constantly circling Earth to keep some solar farms ticking over for a few extra hours a day. Still, it\\'s a project to watch. The consequences of success for astronomers—and anyone else who likes the night sky dark—would be dire. Provided by The Conversation This article is republished from The Conversation under a Creative Commons license. Read the original article . Citation : A US startup plans to deliver \\'sunlight on demand\\' after dark. Can it work? Would we want it to? (2025, October 11) retrieved 13 October 2025 from https://techxplore.com/news/2025-10-startup-sunlight-demand-dark.html This document is subject to copyright. Apart from any fair dealing for the purpose of private study or research, no part may be reproduced without the written permission. The content is provided for information purposes only. Explore further BlueWalker 3, an enormous and bright communications satellite, is genuinely alarming astronomers 29 shares Facebook Twitter Email Feedback to editors Featured Last Comments Popular Size doesn\\'t matter: Just a small number of malicious files can corrupt LLMs of any size Oct 10, 2025 2 Scientists create world\\'s first chip that combines 2D materials with conventional silicon circuitry Oct 9, 2025 0 People-pleasing chatbots may boost your ego, but they can weaken your judgment Oct 8, 2025 0 Friction-based landing gear enables drones to safely land on fast-moving vehicles Oct 7, 2025 0 \\'FlyingToolbox\\' drone system achieves accurate mid-air tool exchange despite airflow interference Oct 6, 2025 0 Old tricks, new tech: Scams in the age of AI Oct 11, 2025 AI-based method can optimize photovoltaic-battery storage systems Oct 10, 2025 The spy who came in from the Wi-Fi: Beware of radio network surveillance Oct 10, 2025 Biohybrid leaf mimics photosynthesis to turn CO₂ and sunlight into useful chemicals Oct 10, 2025 Size doesn\\'t matter: Just a small number of malicious files can corrupt LLMs of any size Oct 10, 2025 Prototype LED as thin as wallpaper can glow like the sun Oct 10, 2025 \\'Chinese lantern\\' structure shifts into more than a dozen shapes for various applications Oct 10, 2025 Light-controlled electron gas hints at future of ultra-fast electronics Oct 10, 2025 Software tool shows clear advantage in water purity prediction Oct 9, 2025 Scientists create world\\'s first chip that combines 2D materials with conventional silicon circuitry Oct 9, 2025 1 2 Related Stories BlueWalker 3, an enormous and bright communications satellite, is genuinely alarming astronomers Dec 1, 2022 Amazon launches its first internet satellites to compete against SpaceX\\'s Starlinks Apr 29, 2025 New Galileo satellites operational after successful in-orbit testing Sep 5, 2024 Space reflectors could ensure bright future for solar power farms Feb 5, 2024 SpaceX gets nod to put 12,000 satellites in orbit Nov 16, 2018 SpaceX aims for launch after sunset tonight from Cape Canaveral May 6, 2025 Recommended for you Biohybrid leaf mimics photosynthesis to turn CO₂ and sunlight into useful chemicals Oct 10, 2025 AI-based method can optimize photovoltaic-battery storage systems Oct 10, 2025 High-performance supercapacitor made from upcycled water bottles Oct 9, 2025 US clean energy supply chains projected to fall short of rising demand Oct 9, 2025 Advanced cobalt-based catalysts can boost efficiency in hydrogen fuel cell vehicles and cut costs Oct 9, 2025 Rechargeable magnesium battery prototype achieves stable operation at room temperature Oct 8, 2025 Load comments (0) Get Instant Summarized Text (Gist) A proposed constellation of satellites aims to beam sunlight to Earth after dark using large orbital mirrors, potentially enabling solar farms to operate at night. However, the reflected light would be much dimmer than sunlight, requiring thousands of satellites for modest illumination. The project poses significant risks of severe light pollution, threatening astronomy and disrupting ecosystems. This summary was automatically generated using LLM. Full disclaimer Let us know if there is a problem with our content Use this form if you have come across a typo, inaccuracy or would like to send an edit request for the content on this page. For general inquiries, please use our contact form . For general feedback, use the public comments section below (please adhere to guidelines ). Please select the most appropriate category to facilitate processing of your request -- please select one -- Compliments / Critique Typos / Errors / Inaccuracies Edit / Removal request Your message to the editors Your email (optional, only if you\\'d like a response) Send Feedback Thank you for taking time to provide your feedback to the editors. Your feedback is important to us. However, we do not guarantee individual replies due to the high volume of messages. E-mail the story A US startup plans to deliver \\'sunlight on demand\\' after dark. Can it work? Would we want it to? Your friend\\'s email Your email I would like to subscribe to Science X Newsletter. Learn more Your name Note Your email address is used only to let the recipient know who sent the email. Neither your address nor the recipient\\'s address will be used for any other purpose. ",
        "Description": "A proposed constellation of satellites has astronomers very worried. Unlike satellites that reflect sunlight and produce light pollution as an unfortunate byproduct, the ones by US startup Reflect Orbital would produce light ...",
        "EmergingRiskName": ["Artificial Intelligence", "Climate Change"],
        "Region": "",
        "MiscTopics": ["Construction Industry"],
        "NAICSCODE": ["221114", "334413", "334516"],
        "NAICSDescription": ["Solar Electric Power Generation", "Semiconductor and Related Device Manufacturing", "Analytical Laboratory Instrument Manufacturing"],
        "ReasonIdentified": "The proposed satellite constellation for beaming sunlight to Earth presents significant liability and regulatory concerns for insurers. The potential for severe light pollution poses risks to astronomy and ecosystems, while technical feasibility issues raise questions about business interruption coverage. Insurers should carefully assess the environmental impacts and compliance challenges associated with this emerging technology.",
        "Source": "rss-feed",
        "source_meta": {
            "rss_entry": "A US startup plans to deliver 'sunlight on demand' after dark. Can it work? Would we want it to?",
            "title": ""
        },
        "Tag": "Potential New Trend",
        "Title": "A US startup plans to deliver 'sunlight on demand' after dark. Can it work? Would we want it to?"
    }
    
    
    # sample_document = {
    #     "uniqueid": "article_001",
    #     "name": "Introduction to OpenSearch",
    #     "title_t_en": "Getting Started with OpenSearch",
    #     "content_t": "OpenSearch is a powerful search and analytics engine...",
    #     "shortdescription_t": "A beginner's guide to OpenSearch",
    #     "latestversion": True,
    #     "is_active": True,
    #     "article_authorsnames_s": "John Doe",
    #     # "article_topicnames_t": "Technology",
    #     "__smallcreateddate_tdt": "2024-01-15T10:30:00Z",
    #     "__smallupdateddate_tdt": "2024-01-20T15:45:00Z",
    #     "page_category_s": "tutorial",
    #     "category": "education",
    #     # "_version": 1,
    #     "rating": 5
    # }


    result = asyncio.run(os_manager.inject_document(
        index_name=index_name,
        document=sample_document,
        # vector_fields=["Data", "Description", "ReasonIdentified", "Title"],
        chunking_required=True,
        chunking_method="recursive",
        chunk_size=1500,
        chunk_overlap=100,
        generate_embeddings=True  # Set to True when you have Titan configured
    ))

    # print(result)


    # texts = [
    #     sample_document["content_t"],
    #     sample_document["title_t_en"]
    # ]

    # # Generate Titan embeddings
    # embeddings = generate_titan_embeddings(texts, profile_name="Comm-Prop-Sandbox")

    # # Add embeddings to your document
    # if embeddings:
    #     sample_document["content_t_vector"] = embeddings[0]
    #     sample_document["title_t_en_vector"] = embeddings[1]
    
    # print("Inserting single document...")
    # insert_response = os_manager.insert_document(
    #     index_name, 
    #     sample_document
    #     # doc_id="article_001"
    # )
    # print()
    
    # ========== STEP 6: Bulk Insert Documents ==========
    # bulk_documents = [
    #     {
    #         "_id": "article_002",
    #         "uniqueid": "article_002",
    #         "name": "Advanced OpenSearch Queries",
    #         "title_t_en": "Mastering OpenSearch Query DSL",
    #         "content_t": "Learn advanced querying techniques...",
    #         "latestversion": True,
    #         "is_active": True,
    #         "article_authorsnames_s": "Jane Smith",
    #         "__smallcreateddate_tdt": "2024-02-01T09:00:00Z",
    #         "category": "advanced",
    #         "_version": 1,
    #         "rating": 4
    #     },
    #     {
    #         "_id": "article_003",
    #         "uniqueid": "article_003",
    #         "name": "OpenSearch Performance Tuning",
    #         "title_t_en": "Optimizing OpenSearch for Production",
    #         "content_t": "Best practices for production deployments...",
    #         "latestversion": True,
    #         "is_active": False,
    #         "article_authorsnames_s": "Bob Johnson",
    #         "__smallcreateddate_tdt": "2024-02-10T14:30:00Z",
    #         "category": "performance",
    #         "_version": 2,
    #         "rating": 5
    #     }
    # ]
    
    # print("Bulk inserting documents...")
    # bulk_response = os_manager.bulk_insert_documents(index_name, bulk_documents)
    # print()
    
    # ========== STEP 7: Search Documents ==========
    # search_query = {
    #     "query": {
    #         "match": {
    #             "content_t": "OpenSearch"
    #         }
    #     }
    # }
    
    # print("Searching documents...")
    # search_results = os_manager.search_documents(index_name, search_query, size=10)
    # total_hits = search_results.get('hits', {}).get('total', {}).get('value', 0)
    # print(f"✓ Found {total_hits} documents")
    # for hit in search_results.get('hits', {}).get('hits', []):
    #     print(f"  - ID: {hit['_id']}, Title: {hit['_source'].get('title_t_en', 'N/A')}")
    # print()
    
    # ========== STEP 8: Update Document ==========
    # update_data = {
    #     "rating": 5,
    #     "is_active": True
    # }
    
    # print("Updating document...")
    # update_response = os_manager.update_document(index_name, "article_002", update_data)
    # print()
    
    # ========== STEP 9: Get Document by ID ==========
    # print("Retrieving document by ID...")
    # document = os_manager.get_document(index_name, "article_001")
    # if "error" not in document:
    #     print(f"✓ Retrieved document: {document.get('name', 'N/A')}")
    # print()
    
    # ========== STEP 10: Clean up (optional) ==========
    # Uncomment to delete the index
    # print("Deleting index...")
    # delete_response = os_manager.delete_index(index_name)
    # print()
    
    # Close connection
    os_manager.close()
    print("\n" + "="*80)